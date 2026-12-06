use engine_dylib::hyperliquid::{MAX_SCALE_ORDERS, SubmitError, TestnetOrder, scale_limit_price};
use nautilus_model::{
    enums::{OrderType, TimeInForce},
    instruments::Instrument,
    types::{Money, Quantity},
};
use rust_decimal::{Decimal, RoundingStrategy};
use velo_command::{
    dsl::{Action, CompiledCommand, Unit},
    protocol::{CommandError, ScaleOrderOutcome, ScaleOrderResult, ScaleResult},
};

use super::{
    absolute_price, command_error, exact_quantity, percentage::Sizing, record_ack, record_failure,
};
use crate::{
    command::{calculate_amount, invalid},
    live::LiveExecution,
};

pub(super) async fn submit(
    live: &LiveExecution,
    expression: &str,
    command: &CompiledCommand,
    sizing: Option<Sizing>,
) -> Result<ScaleResult, CommandError> {
    let execution = &live.execution;
    let orders = plan(command, execution.instrument(), sizing)?;
    execution.validate_scale(&orders).map_err(command_error)?;
    let orders = orders
        .into_iter()
        .map(|order| {
            execution
                .new_order_identity()
                .map(|identity| (order, identity))
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(command_error)?;
    let intents = orders
        .iter()
        .map(|(order, identity)| live.risk_intent(expression, identity, order))
        .collect::<Result<Vec<_>, _>>()?;
    live.admit_orders(intents).await?;

    let receipts = match execution.submit_scale(&orders).await {
        Ok(receipts) if receipts.len() == orders.len() => receipts,
        Ok(_) => orders
            .iter()
            .map(|_| {
                Err(SubmitError {
                    code: "order_outcome_unknown",
                    message: "The exchange reply did not identify this order".into(),
                })
            })
            .collect(),
        Err(error) => {
            for (_, identity) in &orders {
                record_failure(live, identity, &error).await;
            }
            return Err(command_error(error));
        }
    };
    let mut rows = Vec::with_capacity(orders.len());
    for ((order, identity), receipt) in orders.into_iter().zip(receipts) {
        let outcome = match receipt {
            Ok(report) => {
                record_ack(live, &report).await;
                ScaleOrderOutcome::Accepted(report)
            }
            Err(error) => {
                record_failure(live, &identity, &error).await;
                let message = error.message.chars().take(200).collect::<String>();
                let result = CommandError::new(error.code, message);
                if error.code == "order_outcome_unknown" {
                    ScaleOrderOutcome::Unknown(result)
                } else {
                    ScaleOrderOutcome::Rejected(result)
                }
            }
        };
        rows.push(ScaleOrderResult {
            price: order.price.expect("scale legs are planned as limit orders"),
            quantity: order.quantity,
            cloid: identity.cloid,
            outcome,
        });
    }
    Ok(ScaleResult {
        instrument: execution.instrument().id(),
        orders: rows,
    })
}

fn plan(
    command: &CompiledCommand,
    instrument: &dyn Instrument,
    sizing: Option<Sizing>,
) -> Result<Vec<TestnetOrder>, CommandError> {
    let Action::Scale {
        side,
        amount,
        slices,
        from,
        to,
        cubic,
    } = &command.action
    else {
        return Err(invalid("Expected a scale order"));
    };
    if cubic.is_some() {
        return Err(super::unsupported(
            "Cubic scale sizing requires simulation mode",
        ));
    }
    let count = slices
        .literal()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|count| (2..=MAX_SCALE_ORDERS).contains(count))
        .ok_or_else(|| {
            invalid(format!(
                "Enter a whole order count from 2 to {MAX_SCALE_ORDERS}"
            ))
        })?;
    let from = absolute_price(instrument, from)?;
    let to = absolute_price(instrument, to)?;
    let values = (from.as_decimal(), to.as_decimal());
    let price_range = values.1 - values.0;
    let prices = (0..count)
        .map(|index| match index {
            0 => Ok(from),
            index if index == count - 1 => Ok(to),
            _ => {
                let offset = price_range
                    .checked_mul(Decimal::from(index))
                    .and_then(|offset| offset.checked_div(Decimal::from(count - 1)))
                    .ok_or_else(|| invalid("Could not calculate a scale price"))?;
                let value = values
                    .0
                    .checked_add(offset)
                    .ok_or_else(|| invalid("Could not calculate a scale price"))?;
                scale_limit_price(instrument, value, *side).map_err(command_error)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    if !prices.is_sorted_by(|&a, &b| if from < to { a < b } else { a > b }) {
        return Err(invalid(
            "The price range must provide a distinct valid price for every order",
        ));
    }

    let currency = instrument.quote_currency();
    let sizing = match sizing {
        Some(sizing) => sizing,
        None if amount.unit == Unit::Quantity => Sizing::Base(exact_quantity(instrument, amount)?),
        None if amount.unit == Unit::QuoteAmount => {
            let budget = amount
                .literal()
                .and_then(|value| Decimal::from_str_exact(value).ok())
                .filter(|value| *value > Decimal::ZERO)
                .ok_or_else(|| invalid("Enter an explicit positive quote budget"))?;
            Money::from_decimal_exact(budget, currency).map_err(invalid)?;
            Sizing::Quote(budget)
        }
        None => {
            return Err(invalid(
                "Enter an explicit base quantity, quote budget, or percentage",
            ));
        }
    };
    let sizes = match sizing {
        Sizing::Base(quantity) => {
            let step = instrument.size_increment().raw();
            let lots = quantity.raw() / step;
            let count_raw = count as u128;
            if lots < count_raw {
                return Err(invalid(
                    "The total quantity must provide at least one size increment per order",
                ));
            }
            let (base, remainder) = (lots / count_raw, lots % count_raw);
            (0..count_raw)
                .map(|index| {
                    Quantity::from_raw(
                        (base + u128::from(index < remainder)) * step,
                        instrument.size_precision(),
                    )
                })
                .collect()
        }
        Sizing::Quote(budget) => {
            let count = Decimal::from(count);
            let slice_budget = budget
                .checked_div(count)
                .map(|value| {
                    value.round_dp_with_strategy(
                        u32::from(currency.precision),
                        RoundingStrategy::ToZero,
                    )
                })
                .filter(|value| {
                    value
                        .checked_mul(count)
                        .is_some_and(|total| total <= budget)
                })
                .ok_or_else(|| invalid("Could not evenly allocate the quote budget"))?;
            let slice_amount = slice_budget.to_string();
            prices
                .iter()
                .map(|&price| {
                    let (quantity, _) =
                        calculate_amount(instrument, Unit::QuoteAmount, &slice_amount, price)?;
                    if quantity
                        .as_decimal()
                        .checked_mul(price.as_decimal())
                        .is_none_or(|notional| notional > slice_budget)
                    {
                        return Err(invalid(
                            "A scale order would exceed its share of the quote budget",
                        ));
                    }
                    Ok(quantity)
                })
                .collect::<Result<Vec<_>, _>>()?
        }
    };

    Ok(prices
        .into_iter()
        .zip(sizes)
        .map(|(price, quantity)| TestnetOrder {
            side: *side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            post_only: false,
            quantity,
            price: Some(price),
            trigger_price: None,
            reduce_only: command.reduce_only,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::types::Price;
    use velo_command::dsl::compile;

    #[test]
    fn assigns_base_lots_without_oversizing_and_includes_both_endpoints() {
        let instrument = crate::command::instrument().unwrap();
        let command = compile("scale sell 0.010 into 3 from 51000 to 49001 reduce").unwrap();
        let orders = plan(&command, &instrument, None).unwrap();
        assert_eq!(
            orders
                .iter()
                .map(|order| (order.price.unwrap(), order.quantity))
                .collect::<Vec<_>>(),
            [
                (Price::from("51000"), Quantity::from("0.004")),
                (Price::from("50001"), Quantity::from("0.003")),
                (Price::from("49001"), Quantity::from("0.003"))
            ]
        );
        assert!(
            orders
                .iter()
                .all(|order| order.reduce_only && order.time_in_force == TimeInForce::Gtc)
        );
    }

    #[test]
    fn floors_quote_slices_and_rejects_unrepresentable_plans() {
        let instrument = crate::command::instrument().unwrap();
        let command = compile("scale buy 301$ into 3 from 49000 to 51000").unwrap();
        let orders = plan(&command, &instrument, None).unwrap();
        let total: Decimal = orders
            .iter()
            .map(|order| order.quantity.as_decimal() * order.price.unwrap().as_decimal())
            .sum();
        assert_eq!(total, Decimal::from(249));
        for expression in [
            "scale buy 0.002 into 3 from 49000 to 51000",
            "scale buy 0.010 into 3 from 49000 to 49001",
            "scale buy 0.010 into 21 from 49000 to 51000",
            "scale buy 0.010 into 3 from -100 to -300 cubic 0.25",
        ] {
            assert!(
                plan(&compile(expression).unwrap(), &instrument, None).is_err(),
                "{expression}"
            );
        }
    }
}
