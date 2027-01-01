use std::fmt::Display;

use nautilus_model::{
    data::QuoteTick,
    identifiers::{InstrumentId, Symbol},
    instruments::{CryptoPerpetual, Instrument},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use velo_command::{
    command::{Amount, Command, QueryTarget, Side},
    protocol::{CommandError, CommandResult, Environment, LimitResult, MarketEstimate},
};

#[cfg(test)]
pub fn evaluate(
    expression: &str,
    environment: Environment,
    market: Option<(&CryptoPerpetual, QuoteTick)>,
) -> Result<CommandResult, CommandError> {
    let cmd = Command::parse_repl(expression)?;
    let base = CommandResult {
        command: cmd,
        limit: None,
        quote: None,
        market_estimate: None,
        exchange: None,
    };
    match market {
        Some((instrument, quote)) => evaluate_command(base, environment, instrument, Some(quote)),
        None => evaluate_command(base, environment, &instrument()?, None),
    }
}

pub(crate) fn evaluate_command(
    mut result: CommandResult,
    environment: Environment,
    instrument: &dyn Instrument,
    quote: Option<QuoteTick>,
) -> Result<CommandResult, CommandError> {
    let canonical = result.command.clone().canonicalize();
    match &canonical {
        Command::Twap { .. }
        | Command::Query {
            target: QueryTarget::Twap { .. },
        } => return Err(unconfigured_account(environment, "use native TWAP")),
        Command::Limit {
            amount,
            price,
            reduce_only: false,
            ..
        } if !matches!(amount, Amount::Percent(_)) => {
            result.limit = Some(calculate_limit(instrument, *amount, *price)?);
        }
        Command::Query { target } => match target {
            QueryTarget::Quote { .. } => {
                result.quote = Some(velo_engine_core::projections::quote_to_snapshot(
                    &require_market(environment, quote)?,
                ));
            }
            QueryTarget::Balance
            | QueryTarget::Positions { .. }
            | QueryTarget::Orders { .. }
            | QueryTarget::Order { .. }
            | QueryTarget::Fills { .. }
            | QueryTarget::Funding { .. }
            | QueryTarget::Leverage { .. }
                if environment != Environment::Paper =>
            {
                return Err(unconfigured_account(environment, "query the account"));
            }
            _ => {}
        },
        Command::Leverage { .. } if environment != Environment::Paper => {
            return Err(unconfigured_account(environment, "change margin settings"));
        }
        Command::Market {
            side,
            amount,
            reduce_only: false,
            ..
        } if environment == Environment::Testnet && !matches!(amount, Amount::Percent(_)) => {
            let q = require_market(environment, quote)?;
            let ref_px = match side {
                Side::Buy => q.ask_price,
                Side::Sell => q.bid_price,
            };
            if !ref_px.is_positive() {
                return Err(invalid("Market reference price must be positive"));
            }
            let (quantity, notional) = calculate_amount(instrument, *amount, ref_px)?;
            result.quote = Some(velo_engine_core::projections::quote_to_snapshot(&q));
            result.market_estimate = Some(MarketEstimate {
                reference_price: ref_px.as_decimal(),
                quantity: quantity.as_decimal(),
                notional: notional.as_decimal(),
                currency: notional.currency.to_string(),
            });
        }
        _ => {}
    }
    Ok(result)
}

pub(crate) fn unconfigured_account(environment: Environment, action: &str) -> CommandError {
    let code = match environment {
        Environment::Mainnet => "mainnet_account_not_configured",
        Environment::Testnet => "testnet_account_not_configured",
        Environment::Backtest => unreachable!("velod only runs paper, testnet or mainnet"),
        Environment::Paper => {
            return CommandError::new(
                "account_not_configured",
                "Account queries require an exchange account connection",
            );
        }
    };
    CommandError::new(
        code,
        format!("Run `velo start --environment {environment} --live` to {action}"),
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
    quote.ok_or_else(|| {
        CommandError::new(
            "market_data_unavailable",
            format!("A fresh {environment} quote is unavailable for this instrument"),
        )
    })
}

fn calculate_limit(
    instrument: &dyn Instrument,
    amount: Amount,
    raw_price: Decimal,
) -> Result<LimitResult, CommandError> {
    let px = Price::from_decimal_dp(raw_price, instrument.price_precision()).map_err(invalid)?;
    let limit_price = instrument.try_normalize_price(px).map_err(invalid)?;
    if !limit_price.is_positive() {
        return Err(invalid("Limit price must be positive"));
    }
    let (quantity, notional) = calculate_amount(instrument, amount, limit_price)?;
    Ok(LimitResult {
        instrument: instrument.id().to_string(),
        quantity: quantity.as_decimal(),
        limit_price: limit_price.as_decimal(),
        notional: notional.as_decimal(),
        currency: notional.currency.to_string(),
    })
}

pub(crate) fn calculate_amount(
    instrument: &dyn Instrument,
    amount: Amount,
    price: Price,
) -> Result<(Quantity, Money), CommandError> {
    let quantity = match amount {
        Amount::QuoteUsd(usd) => {
            let qty_dec = usd
                .checked_div(price.as_decimal())
                .ok_or_else(|| invalid("Quote amount cannot be converted to quantity"))?;
            instrument
                .try_make_qty_from_decimal(qty_dec, Some(true))
                .map_err(invalid)?
        }
        Amount::Base(base) => instrument
            .try_make_qty_from_decimal(base, Some(true))
            .map_err(invalid)?,
        Amount::Percent(_) => return Err(invalid("Order requires a quantity or quote amount")),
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
        let inst = instrument().unwrap();
        let quote = QuoteTick::new(
            inst.id(),
            Price::from("40000"),
            Price::from("50000"),
            Quantity::from("0.100"),
            Quantity::from("0.100"),
            1.into(),
            2.into(),
        );
        let market = Some((&inst, quote));
        let result = evaluate("query quote", Environment::Testnet, market).unwrap();
        assert_eq!(
            result.quote,
            Some(velo_engine_core::projections::quote_to_snapshot(&quote))
        );
        assert!(result.market_estimate.is_none());

        for (expr, price, qty) in [
            ("buy 1000$", quote.ask_price, Quantity::from("0.020")),
            ("sell 1000$", quote.bid_price, Quantity::from("0.025")),
        ] {
            let res = evaluate(expr, Environment::Testnet, market).unwrap();
            let est = res.market_estimate.unwrap();
            assert_eq!(est.reference_price, price.as_decimal());
            assert_eq!(est.quantity, qty.as_decimal());
            assert_eq!(est.notional, Decimal::from(1000));
            assert_eq!(est.currency, "USDC");
        }
    }

    #[test]
    fn paper_keeps_explicit_limit_without_quotes() {
        let limit = evaluate("limit buy 500$ 50000", Environment::Paper, None)
            .unwrap()
            .limit
            .unwrap();
        assert_eq!(limit.quantity, Quantity::from("0.010").as_decimal());
        assert_eq!(limit.limit_price, Price::from("50000").as_decimal());
        assert_eq!(
            evaluate("query quote", Environment::Paper, None)
                .unwrap_err()
                .code,
            "market_data_unavailable"
        );
    }
}
