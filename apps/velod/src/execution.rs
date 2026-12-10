mod account_operations;
mod attached;
pub(crate) mod close;
mod gain_loss;
mod native;
mod percentage;
mod position_protection;
mod scale;

use std::{num::NonZeroU32, time::Duration};

use engine_dylib::hyperliquid::{
    BatchCancelResult, OrderIdentity, SubmitError, TestnetExecution, TestnetOrder,
};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderType, TimeInForce},
    instruments::Instrument,
    orders::OrderCore,
    reports::{OrderStatusReport, PositionStatusReport},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::time::timeout;
use velo_command::{
    dsl::{Action, CompiledCommand, Expr, Unit},
    protocol::{
        AmendResult, CancelBatchItem, CancelBatchResult, CancelBatchStatus, CancelResult,
        CommandError, CommandResult, ExchangeResult, FundingPayment, PositionDetails,
        TwapCancelResult, TwapHistoryRow,
    },
};

#[cfg(test)]
use crate::strategy::latency_probe;
use crate::{
    command::{calculate_amount, invalid},
    live::LiveExecution,
    risk,
};

const QUERY_TIMEOUT: Duration = Duration::from_secs(10);
// Account-wide orders and positions can require one request per perpetual DEX.
const ACCOUNT_QUERY_TIMEOUT: Duration = Duration::from_secs(17);
const CLOSE_POSITION_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CANCEL_DETAILS: usize = 100;
const MAX_CANCEL_MESSAGE_CHARS: usize = 70;

pub(crate) enum AccountQuery<'a> {
    Balance,
    Positions,
    Orders,
    Order(&'a str),
    History,
    Fills {
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    },
}

impl<'a> AccountQuery<'a> {
    pub(crate) fn from_action(action: &'a Action) -> Option<Self> {
        let Action::Query {
            target,
            instrument: None,
            order_id,
            start_ms,
            end_ms,
            ..
        } = action
        else {
            return None;
        };
        match target.as_str() {
            "balance" | "balances" => Some(Self::Balance),
            "positions" => Some(Self::Positions),
            "orders" => Some(Self::Orders),
            "order" => order_id.as_deref().map(Self::Order),
            "history" => Some(Self::History),
            "fills" => Some(Self::Fills {
                start_ms: *start_ms,
                end_ms: *end_ms,
            }),
            _ => None,
        }
    }

    pub(crate) async fn execute(
        self,
        live: &LiveExecution,
    ) -> Result<ExchangeResult, CommandError> {
        let execution = &live.execution;
        let response = timeout(ACCOUNT_QUERY_TIMEOUT, async {
            match self {
                Self::Balance => execution
                    .account_overview()
                    .await
                    .map(ExchangeResult::Account),
                Self::Positions => execution
                    .account_positions()
                    .await
                    .map(ExchangeResult::Positions),
                Self::Orders => execution
                    .account_open_orders()
                    .await
                    .map(ExchangeResult::Orders),
                Self::Order(id) => execution
                    .account_order_status_report(id, live.instruments())
                    .await
                    .map(ExchangeResult::OrderStatus),
                Self::History => execution
                    .account_order_history(live.instruments())
                    .await
                    .map(ExchangeResult::OrderHistory),
                Self::Fills { start_ms, end_ms } => execution
                    .account_fills(live.instruments(), start_ms, end_ms)
                    .await
                    .map(ExchangeResult::Fills),
            }
        })
        .await
        .map_err(|_| {
            CommandError::new(
                "exchange_query_timeout",
                "Hyperliquid account query timed out",
            )
        })?;
        response.map_err(|error| CommandError::new("exchange_query_failed", error.to_string()))
    }
}

pub async fn execute(
    live: &LiveExecution,
    expression: &str,
    mut result: CommandResult,
    quote: impl FnOnce() -> Option<QuoteTick>,
) -> Result<CommandResult, CommandError> {
    let execution = &live.execution;
    let command = &result.command;
    if command.edge || command.condition.is_some() {
        return Err(unsupported(
            "Conditional orders and edge routing require simulation mode",
        ));
    }
    if !execution.is_perpetual()
        && (command.reduce_only
            || attached::requested(command).is_some()
            || matches!(
                command.action,
                Action::Close { .. }
                    | Action::Protect { .. }
                    | Action::TrailingStop { .. }
                    | Action::Leverage { .. }
                    | Action::Margin { .. }
                    | Action::IsolatedMargin { .. }
            )
            || matches!(&command.action, Action::Query { target, .. } if matches!(target.as_str(), "funding" | "leverage")))
    {
        return Err(CommandError::new(
            "unsupported_market_command",
            "This command requires a perpetual market. For spot or outcomes use buy or sell.",
        ));
    }
    let sizing = live
        .prepare_order(percentage::resolve(execution, command))
        .await?;
    match &command.action {
        Action::Query { target, .. } if target == "quote" => {
            result.quote = Some(require_quote(quote())?);
        }
        Action::Query { target, .. } if target == "twap" => {
            let history = timeout(QUERY_TIMEOUT, execution.twap_history())
                .await
                .map_err(|_| {
                    CommandError::new(
                        "exchange_query_timeout",
                        "Hyperliquid TWAP history query timed out",
                    )
                })?
                .map_err(command_error)?;
            result.exchange = Some(ExchangeResult::TwapHistory(
                history
                    .into_iter()
                    .map(|entry| TwapHistoryRow {
                        twap_id: entry.twap_id,
                        instrument: execution.instrument().id(),
                        side: entry.side,
                        size: entry.size,
                        executed_size: entry.executed_size,
                        executed_notional: entry.executed_notional,
                        minutes: entry.minutes,
                        reduce_only: entry.reduce_only,
                        randomize: entry.randomize,
                        status: entry.status.to_string(),
                        status_description: entry.status_description.chars().take(200).collect(),
                        ts_ms: entry.ts_event.as_millis(),
                    })
                    .collect(),
            ));
        }
        Action::Query {
            target,
            order_id,
            start_ms,
            end_ms,
            ..
        } => {
            result.exchange =
                Some(query(execution, target, order_id.as_deref(), *start_ms, *end_ms).await?);
        }
        Action::Leverage { leverage, mode } => {
            let leverage =
                NonZeroU32::new(*leverage).ok_or_else(|| invalid("Enter a positive leverage"))?;
            result.exchange =
                Some(account_operations::change_settings(live, Some(leverage), *mode).await?);
        }
        Action::Margin { mode } => {
            result.exchange =
                Some(account_operations::change_settings(live, None, Some(*mode)).await?);
        }
        Action::IsolatedMargin { add, amount } => {
            result.exchange = Some(account_operations::adjust_margin(live, *add, amount).await?);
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
        Action::CancelAll => {
            let canceled = execution.cancel_all().await.map_err(command_error)?;
            if !canceled.is_empty() {
                live.request_recovery();
            }
            result.exchange = Some(ExchangeResult::CancelBatch(cancel_summary(canceled)));
        }
        Action::CancelTwap { twap_id } => {
            execution
                .cancel_twap(*twap_id)
                .await
                .map_err(command_error)?;
            result.exchange = Some(ExchangeResult::TwapCancel(TwapCancelResult {
                twap_id: *twap_id,
            }));
        }
        Action::Amend {
            order_id,
            price,
            amount,
        } => {
            let price = price
                .as_ref()
                .map(|price| absolute_price(execution.instrument(), price))
                .transpose()?;
            let quantity = amount
                .as_ref()
                .map(|amount| exact_quantity(execution.instrument(), amount))
                .transpose()?;
            let identity = execution.new_order_identity().map_err(command_error)?;
            let amendment = live
                .prepare_order(async {
                    execution
                        .prepare_amend_limit(order_id.as_str(), price, quantity, &identity)
                        .await
                        .map_err(command_error)
                })
                .await?;
            let reduce_only = amendment.reduce_only();
            let notional = if reduce_only {
                None
            } else {
                Some(risk::notional(
                    amendment.quantity().as_decimal(),
                    amendment.price().as_decimal(),
                )?)
            };
            live.admit_orders(vec![risk::intent(
                expression,
                &identity,
                OrderType::Limit,
                reduce_only,
                notional,
            )])
            .await?;
            match execution.submit_amend(amendment).await {
                Ok((price, quantity)) => {
                    live.request_recovery();
                    result.exchange = Some(ExchangeResult::Amend(AmendResult {
                        order_id: order_id.to_string(),
                        cloid: identity.cloid,
                        limit_price: price,
                        quantity: Some(quantity),
                    }));
                }
                Err(error) => {
                    record_failure(live, &identity, &error).await;
                    return Err(command_error(error));
                }
            }
        }
        Action::Protect { amount, stop, take } => {
            result.exchange = Some(
                position_protection::update(live, expression, amount.as_ref(), stop, take).await?,
            );
        }
        Action::Close { amount } => {
            let (side, position_quantity) = live.prepare_order(current_position(execution)).await?;
            let quantity =
                close_quantity(execution.instrument(), amount.as_ref(), position_quantity)?;
            let order = close::order(execution, side, quantity, require_quote(quote())?)?;
            result.exchange = Some(submit(live, expression, order).await?);
        }
        Action::Scale { .. } => {
            result.exchange = Some(ExchangeResult::Scale(
                scale::submit(live, expression, command, sizing).await?,
            ));
        }
        Action::NativeTwap { .. } | Action::TrailingStop { .. } => {
            result.exchange = Some(native::submit(live, expression, command, sizing, quote).await?);
        }
        Action::Twap { .. } => {
            return Err(unsupported(
                "TWAP with a fixed slice count requires simulation mode. Use 'twap <buy|sell> <amount> over <minutes>' for a venue-managed TWAP.",
            ));
        }
        _ if let Some(prices) = attached::requested(command) => {
            result.exchange =
                Some(attached::submit(live, expression, command, prices, sizing, quote).await?);
        }
        _ => {
            let order = prepare_live_order(command, execution, sizing, quote)?;
            result.exchange = Some(submit(live, expression, order).await?);
        }
    }
    Ok(result)
}

fn cancel_summary(canceled: Vec<BatchCancelResult>) -> CancelBatchResult {
    let mut summary = CancelBatchResult {
        canceled: 0,
        rejected: 0,
        unknown: 0,
        not_sent: 0,
        items: Vec::new(),
    };
    for BatchCancelResult { order_id, result } in canceled {
        let status = match result.as_ref() {
            Ok(()) => {
                summary.canceled += 1;
                CancelBatchStatus::Canceled
            }
            Err(error) if error.code == "cancel_rejected" => {
                summary.rejected += 1;
                CancelBatchStatus::Rejected
            }
            Err(error) if error.code == "cancel_not_sent" => {
                summary.not_sent += 1;
                CancelBatchStatus::NotSent
            }
            Err(_) => {
                summary.unknown += 1;
                CancelBatchStatus::Unknown
            }
        };
        let message = result.err().map(|error| {
            if error.message.chars().count() <= MAX_CANCEL_MESSAGE_CHARS {
                error.message
            } else {
                let prefix: String = error
                    .message
                    .chars()
                    .take(MAX_CANCEL_MESSAGE_CHARS)
                    .collect();
                format!("{prefix}…")
            }
        });
        summary.items.push(CancelBatchItem {
            order_id,
            status,
            message,
        });
    }
    // Keep unresolved and rejected IDs visible first when the IPC reply must be bounded.
    summary
        .items
        .sort_by_key(|item| matches!(item.status, CancelBatchStatus::Canceled));
    summary.items.truncate(MAX_CANCEL_DETAILS);
    summary
}

async fn submit(
    live: &LiveExecution,
    expression: &str,
    order: TestnetOrder,
) -> Result<ExchangeResult, CommandError> {
    submit_order(live, expression, order)
        .await
        .map(ExchangeResult::Order)
}

async fn submit_order(
    live: &LiveExecution,
    expression: &str,
    order: TestnetOrder,
) -> Result<OrderStatusReport, CommandError> {
    let identity = live.execution.new_order_identity().map_err(command_error)?;
    #[cfg(test)]
    let admission_started = latency_probe::now();
    let admission = live
        .admit_orders(vec![live.risk_intent(expression, &identity, &order)?])
        .await;
    #[cfg(test)]
    latency_probe::elapsed("risk_and_journal", admission_started);
    admission?;

    #[cfg(test)]
    let submit_started = {
        latency_probe::ws_submit(&identity.cloid);
        latency_probe::now()
    };
    let result = live.execution.submit_with_identity(order, &identity).await;
    #[cfg(test)]
    {
        latency_probe::ws_return(&identity.cloid);
        latency_probe::elapsed("adapter_submit_total", submit_started);
    }
    match result {
        Ok(report) => {
            #[cfg(test)]
            let ack_started = latency_probe::now();
            record_ack(live, &report).await;
            #[cfg(test)]
            latency_probe::elapsed("ack_apply", ack_started);
            Ok(report)
        }
        Err(error) => {
            record_failure(live, &identity, &error).await;
            Err(command_error(error))
        }
    }
}

async fn record_ack(live: &LiveExecution, report: &OrderStatusReport) {
    if let Err(error) = live.order_report(report.clone(), true).await {
        live.journal_error("order_acknowledgment", error);
        live.request_recovery();
    }
}

async fn record_failure(live: &LiveExecution, identity: &OrderIdentity, error: &SubmitError) {
    if matches!(
        error.code,
        "order_outcome_unknown" | "amend_outcome_unknown" | "protection_outcome_unknown"
    ) {
        live.request_recovery();
    } else if let Err(error) = live.record_rejection(identity, error).await {
        live.journal_error("order_rejection", error);
    }
}

fn command_error(error: SubmitError) -> CommandError {
    CommandError::new(error.code, error.message)
}

async fn current_position(
    execution: &TestnetExecution,
) -> Result<(OrderSide, Quantity), CommandError> {
    closing_quantity(&position_reports(execution).await?)
}

async fn position_reports(
    execution: &TestnetExecution,
) -> Result<Vec<PositionStatusReport>, CommandError> {
    #[cfg(test)]
    let started = latency_probe::now();
    let result = timeout(CLOSE_POSITION_TIMEOUT, execution.positions()).await;
    #[cfg(test)]
    latency_probe::elapsed("close_positions_http", started);
    result
        .map_err(|_| position_unavailable("the request timed out"))?
        .map_err(position_unavailable)
}

fn position_unavailable(error: impl std::fmt::Display) -> CommandError {
    CommandError::new(
        "position_data_unavailable",
        format!("Could not read the current Hyperliquid position: {error}"),
    )
}

fn closing_quantity(
    positions: &[PositionStatusReport],
) -> Result<(OrderSide, Quantity), CommandError> {
    let mut positions = positions.iter().filter_map(|position| {
        if position.quantity.is_zero() {
            return None;
        }
        OrderCore::closing_side(position.position_side).map(|side| (side, position.quantity))
    });
    let position = positions.next().ok_or_else(|| {
        CommandError::new(
            "no_open_position",
            "There is no open position in the selected perpetual",
        )
    })?;
    if positions.next().is_some() {
        return Err(CommandError::new(
            "ambiguous_position",
            "Hyperliquid reported multiple open positions for the selected market",
        ));
    }
    Ok(position)
}

fn close_quantity(
    instrument: &dyn Instrument,
    amount: Option<&Expr>,
    position: Quantity,
) -> Result<Quantity, CommandError> {
    let Some(amount) = amount else {
        return Ok(position);
    };
    if amount.unit == Unit::Percent {
        return percentage_quantity(instrument, amount, position);
    }
    let quantity = exact_quantity(instrument, amount)?;
    if quantity > position {
        return Err(invalid("Requested quantity exceeds the open position"));
    }
    Ok(quantity)
}

fn exact_quantity(instrument: &dyn Instrument, amount: &Expr) -> Result<Quantity, CommandError> {
    let quantity = amount
        .literal()
        .ok_or_else(|| invalid("Enter an explicit base-asset quantity"))?
        .parse::<Quantity>()
        .map_err(invalid)?;
    let normalized = instrument.try_normalize_qty(quantity).map_err(invalid)?;
    if !quantity.is_positive() || quantity != normalized {
        return Err(invalid(
            "Enter a positive quantity on the instrument's size grid",
        ));
    }
    Ok(normalized)
}

fn percentage_quantity(
    instrument: &dyn Instrument,
    amount: &Expr,
    position: Quantity,
) -> Result<Quantity, CommandError> {
    let percent = amount
        .literal()
        .and_then(|text| Decimal::from_str_exact(text).ok())
        .filter(|percent| *percent > Decimal::ZERO && *percent <= Decimal::ONE_HUNDRED)
        .ok_or_else(|| invalid("Enter a position percentage greater than 0 and at most 100"))?;
    let step = instrument.size_increment().raw();
    let position_lots = position.raw() / step;
    let lots = percentage::floor_units(position_lots, percent);
    if lots == 0 {
        return Err(invalid(
            "The position percentage is too small for one instrument size increment",
        ));
    }
    Ok(Quantity::from_raw(lots * step, instrument.size_precision()))
}

async fn query(
    execution: &TestnetExecution,
    target: &str,
    order_id: Option<&str>,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
) -> Result<ExchangeResult, CommandError> {
    if !matches!(
        target,
        "orders"
            | "positions"
            | "balance"
            | "balances"
            | "order"
            | "fills"
            | "history"
            | "funding"
            | "leverage"
    ) {
        return Err(unsupported(
            "Use query quote, orders, history, twap, positions, balance, fills, funding, leverage, or order <id>",
        ));
    }
    let response = timeout(QUERY_TIMEOUT, async {
        match target {
            "orders" => execution.orders().await.map(ExchangeResult::Orders),
            "history" => execution
                .order_history()
                .await
                .map(ExchangeResult::OrderHistory),
            "positions" => execution.position_details().await.map(|details| {
                ExchangeResult::PositionDetails(
                    details
                        .into_iter()
                        .map(|detail| PositionDetails {
                            position: detail.position,
                            mark_price: detail.mark_price,
                            unrealized_pnl: detail.unrealized_pnl,
                            margin_used: detail.margin_used,
                            leverage: detail.leverage.map(NonZeroU32::get),
                            mode: detail.is_cross.map(account_operations::mode),
                        })
                        .collect(),
                )
            }),
            "balance" | "balances" => execution.account().await.map(ExchangeResult::Account),
            "fills" => match start_ms {
                Some(start_ms) => execution.fills_by_time(start_ms, end_ms).await,
                None => execution.fills().await,
            }
            .map(ExchangeResult::Fills),
            "funding" => execution
                .funding_history(start_ms, end_ms)
                .await
                .map(|payments| {
                    ExchangeResult::Funding(
                        payments
                            .into_iter()
                            .map(|payment| FundingPayment {
                                ts_ms: payment.ts_ms,
                                amount: payment.amount,
                                position_size: payment.position_size,
                                funding_rate: payment.funding_rate,
                            })
                            .collect(),
                    )
                }),
            "leverage" => execution
                .btc_margin_settings()
                .await
                .map(|(leverage, cross)| {
                    ExchangeResult::MarginSettings(account_operations::settings(leverage, cross))
                }),
            _ => execution
                .order_status_report(order_id.unwrap_or_default())
                .await
                .map(ExchangeResult::OrderStatus),
        }
    })
    .await
    .map_err(|_| CommandError::new("exchange_query_timeout", "Hyperliquid query timed out"))?;
    response.map_err(|error| CommandError::new("exchange_query_failed", error.to_string()))
}

fn require_quote(quote: Option<QuoteTick>) -> Result<QuoteTick, CommandError> {
    quote.ok_or_else(|| {
        CommandError::new(
            "market_data_unavailable",
            "A fresh Hyperliquid quote is unavailable",
        )
    })
}

fn prepare_live_order(
    command: &CompiledCommand,
    execution: &TestnetExecution,
    sizing: Option<percentage::Sizing>,
    quote: impl FnOnce() -> Option<QuoteTick>,
) -> Result<TestnetOrder, CommandError> {
    let instrument = execution.instrument();
    prepare_order_with(
        command,
        instrument,
        |side, slippage| {
            execution
                .market_price_with_slippage(&require_quote(quote())?, side, slippage)
                .map_err(invalid)
        },
        |order, amount| match sizing {
            Some(sizing) => sizing.for_order(execution, order),
            None => explicit_order_quantity(instrument, order, amount),
        },
    )
}

pub(crate) fn prepare_order_with(
    command: &CompiledCommand,
    instrument: &dyn Instrument,
    market_price: impl FnOnce(OrderSide, Option<u32>) -> Result<Price, CommandError>,
    quantity: impl FnOnce(&TestnetOrder, &Expr) -> Result<Quantity, CommandError>,
) -> Result<TestnetOrder, CommandError> {
    let (side, amount, order_type, price, trigger_price, time_in_force, post_only) = match &command
        .action
    {
        Action::Market {
            side,
            amount,
            risk: false,
            stop: None,
            slippage_bps,
            ..
        } => (
            *side,
            amount,
            OrderType::Market,
            Some(market_price(*side, *slippage_bps)?),
            None,
            TimeInForce::Ioc,
            false,
        ),
        Action::Limit {
            side,
            amount,
            price,
            time_in_force,
            post_only,
            ..
        } => (
            *side,
            amount,
            OrderType::Limit,
            Some(absolute_price(instrument, price)?),
            None,
            time_in_force.unwrap_or(TimeInForce::Gtc),
            *post_only,
        ),
        Action::Stop {
            side,
            amount: Some(amount),
            price,
            limit_price,
        }
        | Action::Take {
            side,
            amount,
            price,
            limit_price,
        } if matches!(amount.unit, Unit::Quantity | Unit::Percent) => {
            let order_type = match (
                matches!(command.action, Action::Stop { .. }),
                limit_price.is_some(),
            ) {
                (true, false) => OrderType::StopMarket,
                (true, true) => OrderType::StopLimit,
                (false, false) => OrderType::MarketIfTouched,
                (false, true) => OrderType::LimitIfTouched,
            };
            let price_limit = limit_price
                .as_ref()
                .map(|limit| absolute_price(instrument, limit))
                .transpose()?;
            (
                *side,
                amount,
                order_type,
                price_limit,
                Some(absolute_price(instrument, price)?),
                TimeInForce::Gtc,
                false,
            )
        }
        _ => {
            return Err(unsupported(
                "Use a plain market or limit order, or a stop or take order with explicit quantity and trigger price",
            ));
        }
    };
    let mut order = TestnetOrder {
        side,
        order_type,
        quantity: Quantity::zero(instrument.size_precision()),
        price,
        trigger_price,
        time_in_force,
        post_only,
        reduce_only: command.reduce_only,
    };
    order.quantity = quantity(&order, amount)?;
    Ok(order)
}

pub(crate) fn explicit_order_quantity(
    instrument: &dyn Instrument,
    order: &TestnetOrder,
    amount: &Expr,
) -> Result<Quantity, CommandError> {
    if !matches!(amount.unit, Unit::QuoteAmount | Unit::Quantity) {
        return Err(invalid("Enter an explicit base quantity or quote amount"));
    }
    let amount_text = amount
        .literal()
        .ok_or_else(|| invalid("Enter a numeric order amount"))?;
    let sizing_price = order
        .price
        .or(order.trigger_price)
        .ok_or_else(|| invalid("An order price is required"))?;
    let (quantity, _) = calculate_amount(instrument, amount.unit, amount_text, sizing_price)?;
    Ok(quantity)
}

fn absolute_price(instrument: &dyn Instrument, expr: &Expr) -> Result<Price, CommandError> {
    let price = expr
        .literal()
        .ok_or_else(|| invalid("Enter an absolute numeric price"))?
        .parse::<Price>()
        .map_err(invalid)?;
    let normalized = instrument.try_normalize_price(price).map_err(invalid)?;
    if !price.is_positive() || normalized != price {
        return Err(invalid(
            "Enter a positive price on the instrument's price grid",
        ));
    }
    Ok(normalized)
}

fn unsupported(message: &'static str) -> CommandError {
    CommandError::new("unsupported_exchange_command", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        enums::PositionSide,
        identifiers::{AccountId, InstrumentId},
    };
    use velo_command::dsl::compile;

    fn prepare_order(
        command: &CompiledCommand,
        instrument: &dyn Instrument,
        market_price: impl FnOnce(OrderSide, Option<u32>) -> Result<Price, CommandError>,
    ) -> Result<TestnetOrder, CommandError> {
        prepare_order_with(command, instrument, market_price, |order, amount| {
            explicit_order_quantity(instrument, order, amount)
        })
    }

    #[test]
    fn prepares_only_plain_testnet_orders_with_explicit_quantities_or_amounts() {
        let instrument = crate::command::instrument().unwrap();
        let buy = prepare_order(
            &compile("buy 500$").unwrap(),
            &instrument,
            |side, slippage| {
                assert_eq!(side, OrderSide::Buy);
                assert_eq!(slippage, None);
                Ok(Price::from("51000"))
            },
        )
        .unwrap();
        assert_eq!(buy.order_type, OrderType::Market);
        assert_eq!(buy.quantity, Quantity::from("0.009"));
        assert_eq!(buy.price, Some(Price::from("51000")));

        let limit = prepare_order(
            &compile("limit sell 500$ at 50000 reduce").unwrap(),
            &instrument,
            |_, _| panic!("A limit order does not need a quote"),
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
            |_, _| panic!("An explicit stop does not need a quote"),
        )
        .unwrap();
        assert_eq!(stop.order_type, OrderType::StopMarket);
        assert_eq!(stop.trigger_price, Some(Price::from("40000")));
        assert_eq!(stop.price, None);
    }

    #[test]
    fn prepares_explicit_time_in_force_and_native_trigger_prices() {
        let instrument = crate::command::instrument().unwrap();
        let prepare = |expression| {
            prepare_order(
                &compile(expression).unwrap(),
                &instrument,
                |side, slippage| {
                    assert_eq!(side, OrderSide::Sell);
                    assert_eq!(slippage, Some(45));
                    Ok(Price::from("50000"))
                },
            )
            .unwrap()
        };
        let market = prepare("sell 0.01 slippage 0.45%");
        assert_eq!(market.time_in_force, TimeInForce::Ioc);
        assert!(!market.post_only);
        let alo = prepare("limit buy 0.01 at 50000 tif alo");
        assert_eq!(alo.time_in_force, TimeInForce::Gtc);
        assert!(alo.post_only);
        let ioc = prepare("limit sell 0.01 at 50000 tif ioc");
        assert_eq!(ioc.time_in_force, TimeInForce::Ioc);
        assert!(!ioc.post_only);

        let stop = prepare("stop sell 0.01 at 49000 limit 48990 reduce");
        assert_eq!(stop.order_type, OrderType::StopLimit);
        assert_eq!(stop.trigger_price, Some(Price::from("49000")));
        assert_eq!(stop.price, Some(Price::from("48990")));
        assert!(stop.reduce_only);

        let take = prepare("take sell 0.01 at 51000 reduce");
        assert_eq!(take.order_type, OrderType::MarketIfTouched);
        assert_eq!(take.trigger_price, Some(Price::from("51000")));
        assert_eq!(take.price, None);
        let take = prepare("take sell 0.01 at 51000 limit 50990 reduce");
        assert_eq!(take.order_type, OrderType::LimitIfTouched);
        assert_eq!(take.price, Some(Price::from("50990")));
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
                prepare_order(&command, &instrument, |_, _| Ok(Price::from("50000"))).is_err(),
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
            ("close 25%", Some(Quantity::from("0.002"))),
            ("close 100%", Some(position)),
            ("close 1%", None),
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
