use engine_dylib::hyperliquid::{TestnetExecution, TestnetOrder};
use nautilus_model::{
    enums::OrderSide,
    instruments::{Instrument, InstrumentAny},
    types::Quantity,
};
use rust_decimal::Decimal;
use tokio::time::timeout;
use velo_command::{
    dsl::{Action, CompiledCommand, Unit},
    protocol::CommandError,
};

use super::{CLOSE_POSITION_TIMEOUT, command_error, current_position, percentage_quantity};
use crate::command::invalid;

#[derive(Clone, Copy)]
pub(super) enum Sizing {
    Base(Quantity),
    Quote(Decimal),
}

impl Sizing {
    pub(super) fn at_price(
        self,
        instrument: &dyn Instrument,
        price: Decimal,
    ) -> Result<Quantity, CommandError> {
        match self {
            Self::Base(quantity) => Ok(quantity),
            Self::Quote(budget) => {
                let raw = budget.checked_div(price).ok_or_else(|| {
                    invalid("Could not convert the available quote balance to quantity")
                })?;
                let quantity = on_size_grid(instrument, raw)?;
                if quantity
                    .as_decimal()
                    .checked_mul(price)
                    .is_some_and(|cost| cost <= budget)
                {
                    return Ok(quantity);
                }
                // The decimal quotient can round up at an exact lot boundary.
                quantity
                    .checked_sub(instrument.size_increment())
                    .filter(Quantity::is_positive)
                    .ok_or_else(percentage_too_small)
            }
        }
    }

    pub(super) fn for_order(
        self,
        execution: &TestnetExecution,
        order: &TestnetOrder,
    ) -> Result<Quantity, CommandError> {
        match self {
            Self::Base(quantity) => Ok(quantity),
            Self::Quote(_) => self.at_price(
                execution.instrument(),
                execution.order_wire_price(order).map_err(command_error)?,
            ),
        }
    }
}

pub(super) async fn resolve(
    execution: &TestnetExecution,
    command: &CompiledCommand,
) -> Result<Option<Sizing>, CommandError> {
    let (side, amount) = match &command.action {
        Action::Market {
            side,
            amount,
            risk: false,
            stop: None,
            ..
        }
        | Action::Limit { side, amount, .. }
        | Action::Stop {
            side,
            amount: Some(amount),
            ..
        }
        | Action::Take { side, amount, .. }
        | Action::Scale { side, amount, .. }
        | Action::NativeTwap { side, amount, .. }
        | Action::TrailingStop { side, amount, .. }
            if amount.unit == Unit::Percent =>
        {
            (*side, amount)
        }
        _ => return Ok(None),
    };
    let percent = amount
        .literal()
        .and_then(|value| Decimal::from_str_exact(value).ok())
        .filter(|value| *value > Decimal::ZERO && *value <= Decimal::ONE_HUNDRED)
        .ok_or_else(|| invalid("Enter an order percentage greater than 0 and at most 100"))?;
    let instrument = execution.instrument();
    let sizing = if command.reduce_only {
        let (closing_side, position) = current_position(execution).await?;
        if side != closing_side {
            return Err(invalid(
                "The side of a reduce-only percentage order must close the current position",
            ));
        }
        Sizing::Base(percentage_quantity(instrument, amount, position)?)
    } else if execution.is_perpetual() {
        let capacity = timeout(CLOSE_POSITION_TIMEOUT, execution.perp_trade_capacity(side))
            .await
            .map_err(|_| capacity_unavailable("the request timed out"))?
            .map_err(capacity_unavailable)?;
        Sizing::Base(on_size_grid(instrument, portion(capacity, percent)?)?)
    } else if matches!(instrument, InstrumentAny::CurrencyPair(_)) {
        let currency = match side {
            OrderSide::Buy => instrument.quote_currency(),
            OrderSide::Sell => instrument
                .base_currency()
                .ok_or_else(|| invalid("The spot market does not have a base currency"))?,
        };
        let account = timeout(CLOSE_POSITION_TIMEOUT, execution.account())
            .await
            .map_err(|_| capacity_unavailable("the request timed out"))?
            .map_err(capacity_unavailable)?;
        let free = account
            .balances
            .iter()
            .find(|balance| balance.currency == currency)
            .map_or(Decimal::ZERO, |balance| balance.free.as_decimal());
        let amount = portion(free, percent)?;
        if side == OrderSide::Buy {
            Sizing::Quote(amount)
        } else {
            Sizing::Base(on_size_grid(instrument, amount)?)
        }
    } else {
        return Err(CommandError::new(
            "unsupported_market_command",
            "Percentage orders require a perpetual or spot market",
        ));
    };
    Ok(Some(sizing))
}

fn portion(mut available: Decimal, percent: Decimal) -> Result<Decimal, CommandError> {
    if available <= Decimal::ZERO {
        return Err(CommandError::new(
            "no_available_order_capacity",
            "There is no available order capacity for this side and instrument",
        ));
    }
    // Increase precision without changing the available amount, then floor the product.
    available.rescale(Decimal::MAX_SCALE);
    let units = floor_units(available.mantissa().unsigned_abs(), percent);
    Ok(Decimal::from_i128_with_scale(
        units as i128,
        available.scale(),
    ))
}

pub(super) fn floor_units(units: u128, percent: Decimal) -> u128 {
    let mut digits = percent.mantissa().unsigned_abs();
    let mut portion = 0;
    // Scale by 100 and the decimal places one digit at a time.
    for _ in 0..percent.scale() + 2 {
        portion = (portion + units * (digits % 10)) / 10;
        digits /= 10;
    }
    portion + units * digits
}

fn on_size_grid(instrument: &dyn Instrument, amount: Decimal) -> Result<Quantity, CommandError> {
    instrument
        .try_make_qty_from_decimal(amount, Some(true))
        .map_err(invalid)?
        .checked_floor_to_increment(instrument.size_increment())
        .and_then(|quantity| quantity.checked_rescale(instrument.size_precision()))
        .filter(Quantity::is_positive)
        .ok_or_else(percentage_too_small)
}

fn percentage_too_small() -> CommandError {
    invalid("The order percentage is too small for one instrument size increment")
}

fn capacity_unavailable(error: impl std::fmt::Display) -> CommandError {
    CommandError::new(
        "order_capacity_unavailable",
        format!("Could not read the available order capacity from Hyperliquid: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentage_quantities_floor_to_the_instrument_lot() {
        let instrument = crate::command::instrument().unwrap();
        let decimal = |value| Decimal::from_str_exact(value).unwrap();
        let base = portion(decimal("0.039"), decimal("12.5")).unwrap();
        assert_eq!(
            on_size_grid(&instrument, base).unwrap(),
            Quantity::from("0.004")
        );
        let quote = Sizing::Quote(portion(decimal("1200.01"), decimal("25.5")).unwrap());
        assert_eq!(
            quote.at_price(&instrument, decimal("51000")).unwrap(),
            Quantity::from("0.006")
        );
        assert!(quote.at_price(&instrument, decimal("999999")).is_err());
        let one_lot = decimal("0.001");
        let almost_all = decimal("99.99999999999999999999999999");
        assert!(on_size_grid(&instrument, portion(one_lot, almost_all).unwrap()).is_err());
        assert_eq!(
            on_size_grid(&instrument, portion(one_lot, Decimal::ONE_HUNDRED).unwrap()).unwrap(),
            Quantity::from("0.001")
        );
        assert_eq!(
            portion(Decimal::ZERO, decimal("100")).unwrap_err().code,
            "no_available_order_capacity"
        );
    }

    #[test]
    fn percentage_sizing_obeys_instrument_lots_and_strict_quote_budgets() {
        let mut instrument = crate::command::instrument().unwrap();
        let decimal = |value| Decimal::from_str_exact(value).unwrap();
        instrument.size_increment = Quantity::from("0.005");
        assert_eq!(
            on_size_grid(&instrument, decimal("0.009"))
                .unwrap()
                .to_string(),
            "0.005"
        );
        assert!(on_size_grid(&instrument, decimal("0.004")).is_err());
        let budget = decimal("499.99999999999999999999999999");
        let price = decimal("50000");
        assert_eq!(budget.checked_div(price), Some(decimal("0.010")));
        assert_eq!(
            Sizing::Quote(budget).at_price(&instrument, price).unwrap(),
            Quantity::from("0.005")
        );
        instrument.size_increment = Quantity::from("0.05");
        assert_eq!(
            on_size_grid(&instrument, decimal("0.099"))
                .unwrap()
                .to_string(),
            "0.050"
        );
    }
}
