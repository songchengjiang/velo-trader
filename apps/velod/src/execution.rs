use std::time::Duration;

use engine_dylib::hyperliquid::{TestnetExecution, TestnetOrder};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderType, PositionSide},
    instruments::{CryptoPerpetual, Instrument},
    reports::PositionStatusReport,
    types::{Price, Quantity},
};
use tokio::time::timeout;
use velo_command::{
    dsl::{Action, CompiledCommand, Expr, Unit},
    protocol::{CancelResult, CommandError, CommandResult, ExchangeResult},
};

use crate::{
    command::{calculate_amount, compile_result, invalid},
    live::LiveExecution,
};

const QUERY_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_POSITION_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn execute(
    live: &LiveExecution,
    expression: &str,
    quote: impl FnOnce() -> Option<QuoteTick>,
) -> Result<CommandResult, CommandError> {
    let execution = &live.execution;
    let mut result = compile_result(expression)?;
    let command = &result.command;
    if command.edge || command.condition.is_some() {
        return Err(unsupported(
            "Conditional orders and edge routing require simulation mode",
        ));
    }
    match &command.action {
        Action::Query { target, .. } if target == "quote" => {
            result.quote = Some(require_quote(quote())?);
        }
        Action::Query { target, order_id } => {
            result.exchange = Some(query(execution, target, order_id.as_deref()).await?);
        }
        Action::Cancel { order_id } => {
            let canceled = execution.cancel(order_id.as_str()).await;
            if !canceled.as_ref().is_err_and(|error| {
                matches!(error.code, "invalid_order_id" | "execution_unavailable")
            }) {
                live.request_recovery();
            }
            canceled.map_err(|error| CommandError::new(error.code, error.message))?;
            result.exchange = Some(ExchangeResult::Cancel(CancelResult {
                order_id: order_id.to_string(),
            }));
        }
        Action::Close { amount } => {
            let positions = timeout(CLOSE_POSITION_TIMEOUT, execution.positions())
                .await
                .map_err(|_| position_unavailable("the request timed out"))?
                .map_err(position_unavailable)?;
            let (side, position_quantity) = closing_quantity(&positions)?;
            let quantity =
                close_quantity(execution.instrument(), amount.as_ref(), position_quantity)?;
            let price = execution
                .market_price(&require_quote(quote())?, side)
                .map_err(invalid)?;
            result.exchange = Some(
                submit(
                    live,
                    expression,
                    TestnetOrder {
                        side,
                        order_type: OrderType::Market,
                        quantity,
                        price: Some(price),
                        trigger_price: None,
                        reduce_only: true,
                    },
                )
                .await?,
            );
        }
        _ => {
            let order = prepare_order(command, execution.instrument(), |side| {
                execution
                    .market_price(&require_quote(quote())?, side)
                    .map_err(invalid)
            })?;
            result.exchange = Some(submit(live, expression, order).await?);
        }
    }
    Ok(result)
}

async fn submit(
    live: &LiveExecution,
    expression: &str,
    order: TestnetOrder,
) -> Result<ExchangeResult, CommandError> {
    let identity = live
        .execution
        .new_order_identity()
        .map_err(|error| CommandError::new(error.code, error.message))?;
    if let Err(error) = live
        .journal
        .record_intent(
            &identity.cloid,
            identity.client_order_id.as_str(),
            expression,
        )
        .await
    {
        live.journal_error("order_intent", error);
        return Err(CommandError::new(
            "order_journal_unavailable",
            "Could not save the order intent. No order was submitted.",
        ));
    }
    match live.execution.submit_with_identity(order, &identity).await {
        Ok(report) => {
            if let Err(error) = live.journal.record_ack(&report).await {
                live.journal_error("order_acknowledgment", error);
                live.request_recovery();
            }
            Ok(ExchangeResult::Order(report))
        }
        Err(error) => {
            if matches!(
                error.code,
                "order_rejected" | "invalid_order" | "execution_unavailable"
            ) {
                if let Err(error) = live
                    .journal
                    .record_rejection(&identity.cloid, error.code)
                    .await
                {
                    live.journal_error("order_rejection", error);
                }
            } else {
                live.request_recovery();
            }
            Err(CommandError::new(error.code, error.message))
        }
    }
}

fn position_unavailable(error: impl std::fmt::Display) -> CommandError {
    CommandError::new(
        "position_data_unavailable",
        format!("Could not read the current Hyperliquid testnet BTC position: {error}"),
    )
}

fn closing_quantity(
    positions: &[PositionStatusReport],
) -> Result<(OrderSide, Quantity), CommandError> {
    let mut positions = positions.iter().filter_map(|position| {
        if position.quantity.is_zero() {
            return None;
        }
        match position.position_side {
            PositionSide::Long => Some((OrderSide::Sell, position.quantity)),
            PositionSide::Short => Some((OrderSide::Buy, position.quantity)),
            PositionSide::Flat => None,
        }
    });
    let position = positions.next().ok_or_else(|| {
        CommandError::new(
            "no_open_position",
            "There is no open BTC perpetual position",
        )
    })?;
    if positions.next().is_some() {
        return Err(CommandError::new(
            "ambiguous_position",
            "Hyperliquid reported multiple open BTC positions",
        ));
    }
    Ok(position)
}

fn close_quantity(
    instrument: &CryptoPerpetual,
    amount: Option<&Expr>,
    position: Quantity,
) -> Result<Quantity, CommandError> {
    let Some(amount) = amount else {
        return Ok(position);
    };
    let quantity = amount
        .literal()
        .ok_or_else(|| invalid("Enter an explicit BTC quantity"))?
        .parse::<Quantity>()
        .map_err(invalid)?;
    let normalized = instrument.try_normalize_qty(quantity).map_err(invalid)?;
    if !quantity.is_positive() || quantity != normalized {
        return Err(invalid(
            "Enter a positive BTC quantity on the instrument's size grid",
        ));
    }
    if quantity > position {
        return Err(invalid("Close quantity exceeds the open BTC position"));
    }
    Ok(normalized)
}

async fn query(
    execution: &TestnetExecution,
    target: &str,
    order_id: Option<&str>,
) -> Result<ExchangeResult, CommandError> {
    if !matches!(
        target,
        "orders" | "positions" | "balance" | "balances" | "order" | "fills"
    ) {
        return Err(unsupported(
            "Use query quote, orders, positions, balance, fills, or order <id>",
        ));
    }
    let response = timeout(QUERY_TIMEOUT, async {
        match target {
            "orders" => execution.orders().await.map(ExchangeResult::Orders),
            "positions" => execution.positions().await.map(ExchangeResult::Positions),
            "balance" | "balances" => execution.account().await.map(ExchangeResult::Account),
            "fills" => execution.fills().await.map(ExchangeResult::Fills),
            _ => execution
                .order_status(order_id.unwrap_or_default())
                .await
                .map(ExchangeResult::OrderStatus),
        }
    })
    .await
    .map_err(|_| {
        CommandError::new(
            "testnet_query_timeout",
            "Hyperliquid testnet query timed out",
        )
    })?;
    response.map_err(|error| CommandError::new("testnet_query_failed", error.to_string()))
}

fn require_quote(quote: Option<QuoteTick>) -> Result<QuoteTick, CommandError> {
    quote.ok_or_else(|| {
        CommandError::new(
            "market_data_unavailable",
            "A fresh Hyperliquid testnet BTC quote is unavailable",
        )
    })
}

fn prepare_order(
    command: &CompiledCommand,
    instrument: &CryptoPerpetual,
    market_price: impl FnOnce(OrderSide) -> Result<Price, CommandError>,
) -> Result<TestnetOrder, CommandError> {
    let (side, order_type, amount, sizing_price) = match &command.action {
        Action::Market {
            side,
            amount,
            risk: false,
            stop: None,
        } => (*side, OrderType::Market, amount, market_price(*side)?),
        Action::Limit {
            side,
            amount,
            price,
        } => (
            *side,
            OrderType::Limit,
            amount,
            absolute_price(instrument, price)?,
        ),
        Action::Stop {
            side,
            amount: Some(amount),
            price,
        } if amount.unit == Unit::Quantity => (
            *side,
            OrderType::StopMarket,
            amount,
            absolute_price(instrument, price)?,
        ),
        _ => {
            return Err(unsupported(
                "Testnet execution accepts plain market and limit orders, or a stop with explicit BTC quantity and price",
            ));
        }
    };
    if !matches!(amount.unit, Unit::QuoteAmount | Unit::Quantity) {
        return Err(invalid("Enter an explicit BTC quantity or USDC amount"));
    }
    let amount_text = amount
        .literal()
        .ok_or_else(|| invalid("Enter a numeric order amount"))?;
    let (quantity, _) = calculate_amount(instrument, amount.unit, amount_text, sizing_price)?;
    let stop = order_type == OrderType::StopMarket;
    Ok(TestnetOrder {
        side,
        order_type,
        quantity,
        price: (!stop).then_some(sizing_price),
        trigger_price: stop.then_some(sizing_price),
        reduce_only: command.reduce_only,
    })
}

fn absolute_price(instrument: &CryptoPerpetual, expr: &Expr) -> Result<Price, CommandError> {
    let price = expr
        .literal()
        .ok_or_else(|| invalid("Enter an absolute numeric price"))?
        .parse::<Price>()
        .map_err(invalid)?;
    let normalized = instrument.try_normalize_price(price).map_err(invalid)?;
    if !price.is_positive() || normalized != price {
        return Err(invalid(
            "Enter a positive price on the testnet instrument's price grid",
        ));
    }
    Ok(normalized)
}

fn unsupported(message: &'static str) -> CommandError {
    CommandError::new("unsupported_testnet_command", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::identifiers::{AccountId, InstrumentId};
    use velo_command::dsl::compile;

    #[test]
    fn prepares_only_plain_testnet_orders_with_explicit_quantities_or_amounts() {
        let instrument = crate::command::instrument().unwrap();
        let buy = prepare_order(&compile("buy 500$").unwrap(), &instrument, |side| {
            assert_eq!(side, OrderSide::Buy);
            Ok(Price::from("51000"))
        })
        .unwrap();
        assert_eq!(buy.order_type, OrderType::Market);
        assert_eq!(buy.quantity, Quantity::from("0.009"));
        assert_eq!(buy.price, Some(Price::from("51000")));

        let limit = prepare_order(
            &compile("limit sell 500$ at 50000 reduce").unwrap(),
            &instrument,
            |_| panic!("A limit order does not need a quote"),
        )
        .unwrap();
        assert_eq!(limit.order_type, OrderType::Limit);
        assert_eq!(limit.side, OrderSide::Sell);
        assert_eq!(limit.quantity, Quantity::from("0.010"));
        assert_eq!(limit.price, Some(Price::from("50000")));
        assert!(limit.reduce_only);

        let stop = prepare_order(
            &compile("stop sell 0.01 at 40000").unwrap(),
            &instrument,
            |_| panic!("An explicit stop does not need a quote"),
        )
        .unwrap();
        assert_eq!(stop.order_type, OrderType::StopMarket);
        assert_eq!(stop.trigger_price, Some(Price::from("40000")));
        assert_eq!(stop.price, None);
    }

    #[test]
    fn rejects_algorithm_orders_and_unsupported_parameters_before_dispatch() {
        let instrument = crate::command::instrument().unwrap();
        for expression in [
            "swarm sell 0.01 into 5",
            "buy risk 500$ stop 40000",
            "buy 50%",
            "buy @amount",
            "stop sell at 40000",
            "limit buy 0.01 at $mid",
            "limit buy 0.01 at 50000.1",
        ] {
            let command = compile(expression).unwrap();
            assert!(
                prepare_order(&command, &instrument, |_| Ok(Price::from("50000"))).is_err(),
                "{expression}"
            );
        }
    }

    #[test]
    fn close_uses_full_position_or_an_exact_partial_quantity() {
        let instrument = crate::command::instrument().unwrap();
        let position = Quantity::from("0.010");
        assert_eq!(
            close_quantity(&instrument, None, position).unwrap(),
            position
        );
        for (expression, expected) in [
            ("close 0.002", Some(Quantity::from("0.002"))),
            ("close 0.010", Some(position)),
            ("close 0.0025", None),
            ("close 0.011", None),
        ] {
            let Action::Close { amount } = compile(expression).unwrap().action else {
                panic!("Expected a close order");
            };
            assert_eq!(
                close_quantity(&instrument, amount.as_ref(), position).ok(),
                expected
            );
        }
    }

    #[test]
    fn close_uses_the_side_opposite_the_net_position() {
        let quantity = Quantity::from("0.010");
        let report = |side| {
            PositionStatusReport::new(
                AccountId::from("HYPERLIQUID-001"),
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                side,
                if side == PositionSide::Flat {
                    Quantity::zero(3)
                } else {
                    quantity
                },
                0.into(),
                0.into(),
                None,
                None,
                None,
            )
        };
        assert_eq!(
            closing_quantity(&[report(PositionSide::Long)]).unwrap(),
            (OrderSide::Sell, quantity)
        );
        assert_eq!(
            closing_quantity(&[report(PositionSide::Short)]).unwrap(),
            (OrderSide::Buy, quantity)
        );
        assert_eq!(closing_quantity(&[]).unwrap_err().code, "no_open_position");
        assert_eq!(
            closing_quantity(&[report(PositionSide::Flat)])
                .unwrap_err()
                .code,
            "no_open_position"
        );
        assert_eq!(
            closing_quantity(&[report(PositionSide::Long), report(PositionSide::Short)])
                .unwrap_err()
                .code,
            "ambiguous_position"
        );
    }
}
