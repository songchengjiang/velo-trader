use engine_dylib::hyperliquid::{SubmitError, TrailingRetracement};
use nautilus_model::{
    data::QuoteTick,
    enums::OrderSide,
    instruments::{Instrument, InstrumentAny},
    types::Quantity,
};
use rust_decimal::Decimal;
use velo_command::{
    dsl::{Action, CompiledCommand, Expr, Unit},
    protocol::{CommandError, ExchangeResult, TrailingStopPlacedResult, TwapPlacedResult},
};

use super::{absolute_price, command_error, exact_quantity, percentage, require_quote};
use crate::{
    command::{calculate_amount, invalid},
    journal::NativeOutcome,
    live::LiveExecution,
};

pub(super) async fn submit(
    live: &LiveExecution,
    expression: &str,
    command: &CompiledCommand,
    sizing: Option<percentage::Sizing>,
    quote: impl FnOnce() -> Option<QuoteTick>,
) -> Result<ExchangeResult, CommandError> {
    let execution = &live.execution;
    let instrument = execution.instrument();
    let reduce_only = command.reduce_only;
    match &command.action {
        Action::NativeTwap {
            side,
            amount,
            minutes,
            randomize,
        } => {
            if matches!(instrument, InstrumentAny::BinaryOption(_)) {
                return Err(CommandError::new(
                    "unsupported_market_command",
                    "Native TWAP requires a perpetual or spot instrument",
                ));
            }
            let quantity = quantity_at_submission(instrument, *side, amount, sizing, quote)?;
            let attempt = save_attempt(live, expression, reduce_only).await?;
            let response = execution
                .submit_twap(*side, quantity, *minutes, reduce_only, *randomize)
                .await;
            let twap_id = record_outcome(live, attempt, response).await?;
            Ok(ExchangeResult::TwapPlaced(TwapPlacedResult {
                instrument: instrument.id(),
                side: *side,
                quantity,
                twap_id,
                minutes: *minutes,
                randomize: *randomize,
                reduce_only,
            }))
        }
        Action::TrailingStop {
            side,
            amount,
            retracement,
            activation_price,
        } => {
            let retracement = trailing_retracement(instrument, retracement)?;
            let activation_price = activation_price
                .as_ref()
                .map(|price| absolute_price(instrument, price))
                .transpose()?;
            let quantity = quantity_at_submission(instrument, *side, amount, sizing, quote)?;
            let (retracement_percent, retracement_price) = match &retracement {
                TrailingRetracement::Percent(value) => (Some(*value), None),
                TrailingRetracement::Price(value) => (None, Some(*value)),
            };
            let attempt = save_attempt(live, expression, reduce_only).await?;
            let response = execution
                .submit_trailing_stop(*side, quantity, retracement, activation_price, reduce_only)
                .await;
            let order_id = record_outcome(live, attempt, response).await?;
            Ok(ExchangeResult::TrailingStopPlaced(
                TrailingStopPlacedResult {
                    instrument: instrument.id(),
                    side: *side,
                    quantity,
                    order_id,
                    retracement_percent,
                    retracement_price,
                    activation_price,
                    reduce_only,
                },
            ))
        }
        _ => Err(invalid("Expected a native TWAP or trailing stop")),
    }
}

async fn save_attempt(
    live: &LiveExecution,
    expression: &str,
    reduce_only: bool,
) -> Result<i64, CommandError> {
    live.journal
        .admit_native_risk(
            live.execution.instrument().id().to_string(),
            expression.to_owned(),
            reduce_only,
        )
        .await
        .map_err(|error| live.admission_error(error))
}

async fn record_outcome(
    live: &LiveExecution,
    attempt: i64,
    response: Result<u64, SubmitError>,
) -> Result<u64, CommandError> {
    let outcome = match &response {
        Ok(id) => NativeOutcome::Accepted(*id),
        Err(error)
            if matches!(
                error.code,
                "twap_order_outcome_unknown" | "trailing_stop_outcome_unknown"
            ) =>
        {
            live.request_recovery();
            return Err(CommandError::new(
                error.code,
                format!("{} (request native-{attempt})", error.message),
            ));
        }
        Err(_) => NativeOutcome::Rejected,
    };
    if let Err(error) = live.journal.record_native_outcome(attempt, outcome).await {
        live.journal_error("native_order_identifier", error);
        live.request_recovery();
    }
    response.map_err(command_error)
}

fn quantity_at_submission(
    instrument: &dyn Instrument,
    side: OrderSide,
    amount: &Expr,
    sizing: Option<percentage::Sizing>,
    quote: impl FnOnce() -> Option<QuoteTick>,
) -> Result<Quantity, CommandError> {
    if let Some(sizing) = sizing {
        return match sizing {
            percentage::Sizing::Base(quantity) => Ok(quantity),
            percentage::Sizing::Quote(_) => {
                sizing.at_price(instrument, require_quote(quote())?.ask_price.as_decimal())
            }
        };
    }
    match amount.unit {
        Unit::Quantity => exact_quantity(instrument, amount),
        Unit::QuoteAmount => {
            let amount = amount
                .literal()
                .ok_or_else(|| invalid("Enter an explicit quote amount"))?;
            let quote = require_quote(quote())?;
            let price = if side == OrderSide::Buy {
                quote.ask_price
            } else {
                quote.bid_price
            };
            let (quantity, _) = calculate_amount(instrument, Unit::QuoteAmount, amount, price)?;
            Ok(quantity)
        }
        _ => Err(invalid("Enter an explicit base quantity or quote amount")),
    }
}

fn trailing_retracement(
    instrument: &dyn Instrument,
    expression: &Expr,
) -> Result<TrailingRetracement, CommandError> {
    if expression.unit == Unit::Percent {
        let percent = expression
            .literal()
            .and_then(|decimal| Decimal::from_str_exact(decimal).ok())
            .filter(|decimal| *decimal > Decimal::ZERO)
            .ok_or_else(|| invalid("Enter a positive retracement percentage"))?;
        return Ok(TrailingRetracement::Percent(percent));
    }
    absolute_price(instrument, expression).map(TrailingRetracement::Price)
}

#[cfg(test)]
mod tests {
    use nautilus_model::types::Price;
    use velo_command::dsl::compile;

    use super::*;

    #[test]
    fn native_quantity_uses_no_quote_for_base_size_and_floors_quote_sizing() {
        let instrument = crate::command::instrument().unwrap();
        let size = |command| {
            let Action::NativeTwap { amount, .. } = compile(command).unwrap().action else {
                panic!("expected native TWAP");
            };
            amount
        };
        let explicit = size("twap buy 0.01 over 5");
        assert_eq!(
            quantity_at_submission(&instrument, OrderSide::Buy, &explicit, None, || {
                panic!("explicit quantity requires no quote")
            })
            .unwrap(),
            Quantity::from("0.010"),
        );
        let quote = QuoteTick::new(
            instrument.id(),
            Price::from("40000"),
            Price::from("50000"),
            Quantity::from("1"),
            Quantity::from("1"),
            1.into(),
            1.into(),
        );
        let notional = size("twap buy 500$ over 10");
        for (side, expected) in [(OrderSide::Buy, "0.010"), (OrderSide::Sell, "0.012")] {
            assert_eq!(
                quantity_at_submission(&instrument, side, &notional, None, || Some(quote)).unwrap(),
                Quantity::from(expected),
            );
        }
        let error = quantity_at_submission(&instrument, OrderSide::Buy, &notional, None, || None)
            .unwrap_err();
        assert_eq!(error.code, "market_data_unavailable");
    }

    #[test]
    fn inputs_keep_retracement_percentage_separate_from_price_distance() {
        let instrument = crate::command::instrument().unwrap();
        for expression in ["trailing sell 0.01 by 1.25%", "trailing sell 0.01 by 500"] {
            let Action::TrailingStop { retracement, .. } = compile(expression).unwrap().action
            else {
                panic!("expected trailing stop");
            };
            match trailing_retracement(&instrument, &retracement).unwrap() {
                TrailingRetracement::Percent(value) => {
                    assert_eq!(value, Decimal::from_str_exact("1.25").unwrap());
                }
                TrailingRetracement::Price(value) => assert_eq!(value, Price::from("500")),
            }
        }
    }
}
