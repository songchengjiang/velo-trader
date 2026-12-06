use std::num::NonZeroU32;

use engine_dylib::hyperliquid::TestnetExecution;
use nautilus_model::{enums::OrderSide, instruments::Instrument, types::Price};
use rust_decimal::{Decimal, RoundingStrategy};
use tokio::time::timeout;
use velo_command::{
    dsl::{Expr, Unit},
    protocol::{CommandError, ProtectionKind},
};

use super::{CLOSE_POSITION_TIMEOUT, absolute_price, invalid};

#[derive(Clone, Copy)]
pub(super) struct Basis {
    pub price: Decimal,
    pub leverage: NonZeroU32,
}

pub(super) async fn leverage_for(
    execution: &TestnetExecution,
    required: bool,
) -> Result<Option<NonZeroU32>, CommandError> {
    if !required {
        return Ok(None);
    }
    timeout(CLOSE_POSITION_TIMEOUT, execution.btc_leverage())
        .await
        .map_err(|_| leverage_unavailable("the request timed out"))?
        .map(Some)
        .map_err(leverage_unavailable)
}

pub(super) fn trigger_price(
    instrument: &dyn Instrument,
    expression: &Expr,
    basis: Option<Basis>,
    side: OrderSide,
    kind: ProtectionKind,
) -> Result<Price, CommandError> {
    if expression.unit != Unit::Percent {
        return absolute_price(instrument, expression);
    }
    let basis = basis
        .ok_or_else(|| invalid("Gain and loss need a known entry reference price and leverage"))?;
    let percent = expression
        .literal()
        .ok_or_else(|| invalid("Enter a positive percentage for gain or loss"))
        .and_then(|text| Decimal::from_str_exact(text).map_err(invalid))?;
    if percent <= Decimal::ZERO || basis.price <= Decimal::ZERO {
        return Err(invalid(
            "Gain and loss need a positive percentage and reference price",
        ));
    }
    let up = matches!(
        (side, kind),
        (OrderSide::Buy, ProtectionKind::TakeProfit) | (OrderSide::Sell, ProtectionKind::StopLoss)
    );
    let scale = Decimal::from(100 * u64::from(basis.leverage.get()));
    let movement = percent
        .checked_div(scale)
        .and_then(|fraction| basis.price.checked_mul(fraction))
        .ok_or_else(|| invalid("Gain or loss exceeds the supported price range"))?;
    let target = if up {
        basis.price.checked_add(movement)
    } else {
        basis.price.checked_sub(movement)
    }
    .filter(|price| *price > Decimal::ZERO)
    .ok_or_else(|| invalid("Gain or loss must produce a positive trigger price"))?;

    // Hyperliquid floors to the allowed decimal places and significant digits.
    let whole = target.floor().normalize().mantissa().unsigned_abs();
    let digits = whole.checked_ilog10().map_or(0, |log| log + 1);
    let decimal_places =
        u32::from(instrument.min_price_increment_precision()).min(5u32.saturating_sub(digits));
    let rounded =
        target.round_dp_with_strategy(decimal_places, RoundingStrategy::ToNegativeInfinity);
    let price = instrument
        .try_make_price_from_decimal(rounded)
        .map_err(invalid)?;
    let price = instrument.try_normalize_price(price).map_err(invalid)?;
    let correct_direction = if up {
        price.as_decimal() > basis.price
    } else {
        price.as_decimal() < basis.price
    };
    if !price.is_positive() || !correct_direction {
        return Err(invalid(
            "Gain or loss is too small for a valid trigger price on this instrument",
        ));
    }
    Ok(price)
}

fn leverage_unavailable(error: impl std::fmt::Display) -> CommandError {
    CommandError::new(
        "gain_loss_leverage_unavailable",
        format!("Could not read the selected perpetual's leverage for gain or loss: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use velo_command::dsl::{Action, compile};

    use super::*;

    #[test]
    fn percent_gain_and_loss_use_leverage_and_reverse_for_shorts() {
        let instrument = crate::command::instrument().unwrap();
        let Action::Protect { stop, take, .. } = compile("protect sl 5% tp 10%").unwrap().action
        else {
            panic!("expected a protect command");
        };
        let basis = Some(Basis {
            price: 50000.into(),
            leverage: NonZeroU32::new(10).unwrap(),
        });
        for (side, gain, loss) in [
            (OrderSide::Buy, "50500", "49750"),
            (OrderSide::Sell, "49500", "50250"),
        ] {
            assert_eq!(
                trigger_price(&instrument, &take, basis, side, ProtectionKind::TakeProfit).unwrap(),
                Price::from(gain),
            );
            assert_eq!(
                trigger_price(&instrument, &stop, basis, side, ProtectionKind::StopLoss).unwrap(),
                Price::from(loss),
            );
        }
    }

    #[test]
    fn gain_percent_floors_to_a_valid_trigger_grid() {
        let instrument = crate::command::instrument().unwrap();
        let Action::Protect { take, .. } = compile("protect sl 3% tp 7%").unwrap().action else {
            panic!("expected a protect command");
        };
        let basis = Some(Basis {
            price: Decimal::from_str_exact("43188.7").unwrap(),
            leverage: NonZeroU32::new(10).unwrap(),
        });
        assert_eq!(
            trigger_price(
                &instrument,
                &take,
                basis,
                OrderSide::Buy,
                ProtectionKind::TakeProfit
            )
            .unwrap(),
            Price::from("43491"),
        );
    }
}
