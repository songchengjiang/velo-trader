use std::time::Duration;

use engine_dylib::hyperliquid::{TestnetExecution, TestnetOrder};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderType},
    instruments::{CryptoPerpetual, Instrument},
    types::Price,
};
use tokio::time::timeout;
use velo_command::{
    dsl::{Action, CompiledCommand, Expr, Unit},
    protocol::{CommandError, CommandResult, ExchangeResult},
};

use crate::command::{calculate_amount, compile_result, invalid};

const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn execute(
    execution: &TestnetExecution,
    expression: &str,
    quote: Option<QuoteTick>,
) -> Result<CommandResult, CommandError> {
    let mut result = compile_result(expression)?;
    let command = &result.command;
    if command.edge || command.condition.is_some() {
        return Err(unsupported(
            "Conditional orders and edge routing require simulation mode",
        ));
    }
    match &command.action {
        Action::Query { target, .. } if target == "quote" => {
            result.quote = Some(require_quote(quote)?);
        }
        Action::Query { target, order_id } => {
            result.exchange = Some(query(execution, target, order_id.as_deref()).await?);
        }
        _ => {
            let order = prepare_order(command, execution.instrument(), |side| {
                execution
                    .market_price(&require_quote(quote)?, side)
                    .map_err(invalid)
            })?;
            let report = execution
                .submit(order)
                .await
                .map_err(|error| CommandError::new(error.code, error.message))?;
            result.exchange = Some(ExchangeResult::Order(report));
        }
    }
    Ok(result)
}

async fn query(
    execution: &TestnetExecution,
    target: &str,
    order_id: Option<&str>,
) -> Result<ExchangeResult, CommandError> {
    if !matches!(
        target,
        "orders" | "positions" | "balance" | "balances" | "order"
    ) {
        return Err(unsupported(
            "Use query quote, orders, positions, balance, or order <id>",
        ));
    }
    let response = timeout(QUERY_TIMEOUT, async {
        match target {
            "orders" => execution.orders().await.map(ExchangeResult::Orders),
            "positions" => execution.positions().await.map(ExchangeResult::Positions),
            "balance" | "balances" => execution.account().await.map(ExchangeResult::Account),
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
    use nautilus_model::types::Quantity;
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
}
