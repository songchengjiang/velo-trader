use std::fmt::Display;

use nautilus_model::{
    identifiers::{InstrumentId, Symbol},
    instruments::{CryptoPerpetual, Instrument},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use velo_command::{
    dsl::{Action, Unit, compile},
    protocol::{CommandError, CommandResult, LimitResult},
};

pub fn evaluate(expression: &str) -> Result<CommandResult, CommandError> {
    let command = compile(expression)?;
    let limit = match &command.action {
        Action::Limit { amount, price, .. } => amount
            .literal()
            .zip(price.literal())
            .map(|(amount_text, price_text)| calculate_limit(amount.unit, amount_text, price_text))
            .transpose()?,
        _ => None,
    };
    Ok(CommandResult { command, limit })
}

fn calculate_limit(
    unit: Unit,
    amount_text: &str,
    price_text: &str,
) -> Result<LimitResult, CommandError> {
    let instrument = instrument()?;
    let limit_price = instrument
        .try_normalize_price(price_text.parse::<Price>().map_err(invalid)?)
        .map_err(invalid)?;
    if !limit_price.is_positive() {
        return Err(invalid("Limit price must be positive"));
    }
    let quantity = match unit {
        Unit::QuoteAmount => {
            let amount = Decimal::from_str_exact(amount_text).map_err(invalid)?;
            let money =
                Money::from_decimal_exact(amount, instrument.quote_currency()).map_err(invalid)?;
            let quantity = money
                .as_decimal()
                .checked_div(limit_price.as_decimal())
                .ok_or_else(|| invalid("Quote amount cannot be converted to quantity"))?;
            instrument
                .try_make_qty_from_decimal(quantity, Some(true))
                .map_err(invalid)?
        }
        Unit::Quantity | Unit::Scalar | Unit::Unspecified => instrument
            .try_normalize_qty(amount_text.parse::<Quantity>().map_err(invalid)?)
            .map_err(invalid)?,
        _ => return Err(invalid("Limit order requires a quantity or quote amount")),
    };
    if quantity.is_zero() {
        return Err(invalid(
            "Quantity must be positive at the instrument step size",
        ));
    }
    let notional = instrument
        .try_calculate_notional_value(quantity, limit_price, None)
        .map_err(invalid)?;
    Ok(LimitResult {
        instrument: instrument.id(),
        quantity,
        limit_price,
        notional,
    })
}

fn instrument() -> Result<CryptoPerpetual, CommandError> {
    CryptoPerpetual::builder()
        .instrument_id(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"))
        .raw_symbol(Symbol::from("BTC"))
        .base_currency(Currency::BTC())
        .quote_currency(Currency::USDC())
        .settlement_currency(Currency::USDC())
        .is_inverse(false)
        .price_precision(0)
        .size_precision(3)
        .price_increment(Price::from("1"))
        .size_increment(Quantity::from("0.001"))
        .ts_event(0.into())
        .ts_init(0.into())
        .build()
        .map_err(|_| CommandError::new("internal", "Invalid offline instrument fixture"))
}

fn invalid(error: impl Display) -> CommandError {
    CommandError::new("invalid_input", error.to_string())
}
