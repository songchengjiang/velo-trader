use std::fmt::Display;

use nautilus_model::{
    data::QuoteTick,
    enums::OrderSide,
    identifiers::{InstrumentId, Symbol},
    instruments::{CryptoPerpetual, Instrument},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use velo_command::{
    dsl::{Action, Unit, compile},
    protocol::{CommandError, CommandResult, Environment, LimitResult, MarketEstimate},
};

#[cfg(test)]
pub fn evaluate(
    expression: &str,
    environment: Environment,
    market: Option<(&CryptoPerpetual, QuoteTick)>,
) -> Result<CommandResult, CommandError> {
    match market {
        Some((instrument, quote)) => evaluate_compiled(
            compile_result(expression)?,
            environment,
            instrument,
            Some(quote),
        ),
        None => evaluate_compiled(
            compile_result(expression)?,
            environment,
            &instrument()?,
            None,
        ),
    }
}

pub(crate) fn evaluate_compiled(
    mut result: CommandResult,
    environment: Environment,
    instrument: &dyn Instrument,
    quote: Option<QuoteTick>,
) -> Result<CommandResult, CommandError> {
    let command = &result.command;
    let plain = command.condition.is_none() && !command.reduce_only && !command.edge;
    match &command.action {
        Action::Limit { amount, price, .. } if amount.unit != Unit::Percent => {
            if let Some((amount_text, price_text)) = amount.literal().zip(price.literal()) {
                result.limit = Some(calculate_limit(
                    instrument,
                    amount.unit,
                    amount_text,
                    price_text,
                )?);
            }
        }
        Action::Query { target, .. } if plain && target == "quote" => {
            result.quote = Some(require_market(environment, quote)?);
        }
        Action::Query { target, .. }
            if environment != Environment::Paper
                && matches!(
                    target.as_str(),
                    "orders"
                        | "algos"
                        | "positions"
                        | "balance"
                        | "balances"
                        | "order"
                        | "fills"
                        | "history"
                        | "twap"
                        | "funding"
                        | "leverage"
                ) =>
        {
            return Err(unconfigured_account(environment, "query the account"));
        }
        Action::Leverage { .. } | Action::Margin { .. } | Action::IsolatedMargin { .. }
            if environment != Environment::Paper =>
        {
            return Err(unconfigured_account(environment, "change margin settings"));
        }
        Action::Market {
            side,
            amount,
            risk: false,
            stop: None,
            ..
        } if plain && environment == Environment::Testnet && amount.unit != Unit::Percent => {
            if let Some(amount_text) = amount.literal() {
                let quote = require_market(environment, quote)?;
                let reference_price = match side {
                    OrderSide::Buy => quote.ask_price,
                    OrderSide::Sell => quote.bid_price,
                };
                if !reference_price.is_positive() {
                    return Err(invalid("Market reference price must be positive"));
                }
                let (quantity, notional) =
                    calculate_amount(instrument, amount.unit, amount_text, reference_price)?;
                result.quote = Some(quote);
                result.market_estimate = Some(MarketEstimate {
                    reference_price,
                    quantity,
                    notional,
                });
            }
        }
        _ => {}
    }
    Ok(result)
}

pub(crate) fn compile_result(expression: &str) -> Result<CommandResult, CommandError> {
    Ok(CommandResult {
        command: compile(expression)?,
        limit: None,
        quote: None,
        market_estimate: None,
        exchange: None,
    })
}

pub(crate) fn unconfigured_account(environment: Environment, action: &str) -> CommandError {
    let code = match environment {
        Environment::Mainnet => "mainnet_account_not_configured",
        Environment::Testnet => "testnet_account_not_configured",
        Environment::Paper | Environment::Replay => {
            return CommandError::new(
                "account_not_configured",
                "Account queries require an exchange account connection",
            );
        }
    };
    CommandError::new(
        code,
        format!("Run `connect` (or `velo --environment {environment} connect`) to {action}"),
    )
}

fn require_market(
    environment: Environment,
    quote: Option<QuoteTick>,
) -> Result<QuoteTick, CommandError> {
    if environment == Environment::Paper {
        return Err(CommandError::new(
            "market_data_unavailable",
            "Hyperliquid quotes require testnet or mainnet mode",
        ));
    }
    if environment == Environment::Replay {
        return quote.ok_or_else(|| {
            CommandError::new(
                "market_data_unavailable",
                "A fresh replay quote is unavailable for this instrument",
            )
        });
    }
    quote.ok_or_else(|| {
        CommandError::new(
            "market_data_unavailable",
            format!("A fresh Hyperliquid {environment} quote is unavailable for this instrument"),
        )
    })
}

fn calculate_limit(
    instrument: &dyn Instrument,
    unit: Unit,
    amount_text: &str,
    price_text: &str,
) -> Result<LimitResult, CommandError> {
    let limit_price = instrument
        .try_normalize_price(price_text.parse::<Price>().map_err(invalid)?)
        .map_err(invalid)?;
    if !limit_price.is_positive() {
        return Err(invalid("Limit price must be positive"));
    }
    let (quantity, notional) = calculate_amount(instrument, unit, amount_text, limit_price)?;
    Ok(LimitResult {
        instrument: instrument.id(),
        quantity,
        limit_price,
        notional,
    })
}

pub(crate) fn calculate_amount(
    instrument: &dyn Instrument,
    unit: Unit,
    amount_text: &str,
    price: Price,
) -> Result<(Quantity, Money), CommandError> {
    let quantity = match unit {
        Unit::QuoteAmount => {
            let amount = Decimal::from_str_exact(amount_text).map_err(invalid)?;
            let money =
                Money::from_decimal_exact(amount, instrument.quote_currency()).map_err(invalid)?;
            let quantity = money
                .as_decimal()
                .checked_div(price.as_decimal())
                .ok_or_else(|| invalid("Quote amount cannot be converted to quantity"))?;
            instrument
                .try_make_qty_from_decimal(quantity, Some(true))
                .map_err(invalid)?
        }
        Unit::Quantity | Unit::Scalar | Unit::Unspecified => instrument
            .try_normalize_qty(amount_text.parse::<Quantity>().map_err(invalid)?)
            .map_err(invalid)?,
        _ => return Err(invalid("Order requires a quantity or quote amount")),
    };
    if quantity.is_zero() {
        return Err(invalid(
            "Quantity must be positive at the instrument step size",
        ));
    }
    let notional = instrument
        .try_calculate_notional_value(quantity, price, None)
        .map_err(invalid)?;
    Ok((quantity, notional))
}

pub(crate) fn instrument() -> Result<CryptoPerpetual, CommandError> {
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

pub(crate) fn invalid(error: impl Display) -> CommandError {
    CommandError::new("invalid_input", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn testnet_quote_and_market_estimates_use_the_book_side() {
        let instrument = instrument().unwrap();
        let quote = QuoteTick::new(
            instrument.id(),
            Price::from("40000"),
            Price::from("50000"),
            Quantity::from("0.100"),
            Quantity::from("0.100"),
            1.into(),
            2.into(),
        );
        let market = Some((&instrument, quote));
        let result = evaluate("query quote", Environment::Testnet, market).unwrap();
        assert_eq!(result.quote, Some(quote));
        assert!(result.market_estimate.is_none());

        for (expression, price, quantity) in [
            ("buy 1000$", quote.ask_price, Quantity::from("0.020")),
            ("sell 1000$", quote.bid_price, Quantity::from("0.025")),
        ] {
            let result = evaluate(expression, Environment::Testnet, market).unwrap();
            assert_eq!(result.quote, Some(quote));
            let estimate = result.market_estimate.unwrap();
            assert_eq!(estimate.reference_price, price);
            assert_eq!(estimate.quantity, quantity);
            assert_eq!(estimate.notional.to_string(), "1000.00000000 USDC");
        }
    }

    #[test]
    fn testnet_requires_a_quote_only_for_a_supported_estimate_or_quote_query() {
        for expression in ["query quote", "buy 500$"] {
            let error = evaluate(expression, Environment::Testnet, None).unwrap_err();
            assert_eq!(error.code, "market_data_unavailable", "{expression}");
        }

        for expression in [
            "buy 500$ if $spread_bps < 3bps",
            "sell 0.010 reduce",
            "buy 500$ stop 40000",
            "buy risk 500$ stop 40000",
            "buy 500$ --edge",
            "buy @size",
            "sell 100%",
        ] {
            let result = evaluate(expression, Environment::Testnet, None).unwrap();
            assert!(result.quote.is_none(), "{expression}");
            assert!(result.market_estimate.is_none(), "{expression}");
        }
    }

    #[test]
    fn paper_simulation_keeps_explicit_limit_conversion_without_quotes() {
        let market = evaluate("buy 500$", Environment::Paper, None).unwrap();
        assert!(market.quote.is_none());
        assert!(market.market_estimate.is_none());

        let limit = evaluate("limit buy 500$ at 50000", Environment::Paper, None)
            .unwrap()
            .limit
            .unwrap();
        assert_eq!(limit.quantity, Quantity::from("0.010"));
        assert_eq!(limit.limit_price, Price::from("50000"));
        assert_eq!(limit.notional.to_string(), "500.00000000 USDC");

        let error = evaluate("query quote", Environment::Paper, None).unwrap_err();
        assert_eq!(error.code, "market_data_unavailable");
    }
}
