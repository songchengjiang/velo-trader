use std::{collections::BTreeSet, time::Duration};

use engine_dylib::hyperliquid::{TestnetExecution, TestnetOrder};
use futures_util::{StreamExt, stream};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderType, PositionSide, TimeInForce},
    instruments::{Instrument, InstrumentAny},
    types::Quantity,
};
use tokio::time::{Instant, timeout, timeout_at};
use velo_command::protocol::{CloseBatchItem, CloseBatchOutcome, CloseBatchResult, CommandError};

use crate::{
    command::invalid,
    live::LiveExecution,
    market_data::{MarketData, Snapshot},
};

use super::{ACCOUNT_QUERY_TIMEOUT, current_position, position_unavailable, submit_order};

const BATCH_TIMEOUT: Duration = Duration::from_secs(35);
const QUOTE_TIMEOUT: Duration = Duration::from_secs(5);
const CONCURRENT_MARKETS: usize = 8;
const MAX_RESULT_DETAILS: usize = 40;

pub(super) fn order(
    execution: &TestnetExecution,
    side: OrderSide,
    quantity: Quantity,
    quote: QuoteTick,
) -> Result<TestnetOrder, CommandError> {
    let price = execution.market_price(&quote, side).map_err(invalid)?;
    Ok(TestnetOrder {
        side,
        order_type: OrderType::Market,
        time_in_force: TimeInForce::Ioc,
        post_only: false,
        quantity,
        price: Some(price),
        trigger_price: None,
        reduce_only: true,
    })
}

pub(crate) async fn all(
    live: &LiveExecution,
    expression: &str,
    selected: Option<&InstrumentAny>,
    market_data: Option<&MarketData>,
) -> Result<CloseBatchResult, CommandError> {
    let deadline = Instant::now() + BATCH_TIMEOUT;
    let (mut markets, mut items) = (Vec::new(), Vec::new());
    if let Some(instrument) = selected {
        markets.push(instrument);
    } else {
        let positions = timeout(
            ACCOUNT_QUERY_TIMEOUT,
            live.execution.account_perpetual_positions(),
        )
        .await
        .map_err(|_| position_unavailable("the account position request timed out"))?
        .map_err(position_unavailable)?;
        let identifiers: BTreeSet<_> = positions
            .into_iter()
            .filter(|position| {
                !position.quantity.is_zero() && position.position_side != PositionSide::Flat
            })
            .map(|position| position.instrument_id)
            .collect();
        for id in identifiers {
            match live
                .instruments()
                .iter()
                .find(|instrument| instrument.id() == id)
            {
                Some(instrument @ InstrumentAny::CryptoPerpetual(_)) => markets.push(instrument),
                _ => items.push(CloseBatchItem {
                    instrument: id,
                    outcome: CloseBatchOutcome::Failed(CommandError::new(
                        "unknown_instrument",
                        "Position instrument was unavailable in the trading catalog",
                    )),
                }),
            }
        }
    }
    let markets = markets
        .into_iter()
        .map(|instrument| live.for_instrument(instrument))
        .collect::<Vec<_>>();
    let expression = expression.to_owned();
    let market_data = market_data.cloned();
    let completed = stream::iter(markets)
        .map(move |scoped| {
            let expression = expression.clone();
            let market_data = market_data.clone();
            async move {
                CloseBatchItem {
                    instrument: scoped.execution.instrument().id(),
                    outcome: close_one(&scoped, &expression, market_data.as_ref(), deadline).await,
                }
            }
        })
        .buffer_unordered(CONCURRENT_MARKETS)
        .collect::<Vec<_>>()
        .await;
    items.extend(completed);
    items.sort_by_key(|item| (!item.outcome.is_incomplete(), item.instrument));
    let omitted = items.len().saturating_sub(MAX_RESULT_DETAILS);
    items.truncate(MAX_RESULT_DETAILS);
    Ok(CloseBatchResult { items, omitted })
}

async fn close_one(
    live: &LiveExecution,
    expression: &str,
    market_data: Option<&MarketData>,
    deadline: Instant,
) -> CloseBatchOutcome {
    let execution = &live.execution;
    let prepared = timeout_at(deadline, async {
        let (side, quantity) = current_position(execution).await?;
        let cached = market_data
            .and_then(|market_data| {
                market_data
                    .borrow()
                    .as_ref()
                    .and_then(Snapshot::fresh)
                    .map(|(_, quote)| quote)
            })
            .filter(|quote| quote.instrument_id == execution.instrument().id());
        let quote = match cached {
            Some(quote) => quote,
            None => timeout(QUOTE_TIMEOUT, execution.request_close_quote())
                .await
                .map_err(|_| quote_unavailable("quote request timed out"))?
                .map_err(quote_unavailable)?,
        };
        order(execution, side, quantity, quote)
    })
    .await;
    let order = match prepared {
        Ok(Ok(order)) => order,
        Ok(Err(error)) if error.code == "no_open_position" => return CloseBatchOutcome::Flat,
        Ok(Err(error)) => return CloseBatchOutcome::Failed(error),
        Err(_) => return CloseBatchOutcome::Failed(batch_expired()),
    };
    if Instant::now() >= deadline {
        return CloseBatchOutcome::Failed(batch_expired());
    }
    match timeout_at(deadline, submit_order(live, expression, order)).await {
        Ok(Ok(report)) => CloseBatchOutcome::Submitted(report),
        Ok(Err(error)) if error.code == "order_outcome_unknown" => {
            CloseBatchOutcome::Unknown(error)
        }
        Ok(Err(error)) => CloseBatchOutcome::Failed(error),
        Err(_) => {
            live.request_recovery();
            CloseBatchOutcome::Unknown(CommandError::new(
                "order_outcome_unknown",
                "The close timed out during submission. Check query pending and query positions.",
            ))
        }
    }
}

fn batch_expired() -> CommandError {
    CommandError::new(
        "close_batch_timeout",
        "Close all reached its deadline before submission",
    )
}

fn quote_unavailable(error: impl std::fmt::Display) -> CommandError {
    CommandError::new("market_data_unavailable", error.to_string())
}
