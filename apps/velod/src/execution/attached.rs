use engine_dylib::hyperliquid::{
    OrderIdentity, ProtectionKind as VenueProtectionKind, ProtectionOutcome, ProtectionSpec,
    SubmitError, TestnetExecution, TestnetOrder,
};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, PositionSide, TimeInForce},
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::time::timeout;
use velo_command::{
    dsl::{Action, CompiledCommand, Expr, Unit},
    protocol::{
        AttachedProtectionLeg, AttachedProtectionState, CommandError, ExchangeResult,
        ProtectedEntryResult, ProtectionKind,
    },
};

use crate::live::LiveExecution;

use super::{
    CLOSE_POSITION_TIMEOUT, command_error, gain_loss, intent_error, invalid, position_unavailable,
    prepare_order, record_ack, record_failure, require_quote, unsupported,
};

pub(super) struct Prices<'a> {
    sl: Option<&'a Expr>,
    tp: Option<&'a Expr>,
}

struct Leg {
    kind: ProtectionKind,
    price: Price,
    identity: OrderIdentity,
}

impl Leg {
    fn spec(&self) -> ProtectionSpec<'_> {
        ProtectionSpec {
            kind: match self.kind {
                ProtectionKind::StopLoss => VenueProtectionKind::StopLoss,
                ProtectionKind::TakeProfit => VenueProtectionKind::TakeProfit,
            },
            trigger: self.price,
            identity: &self.identity,
        }
    }

    fn result(
        self,
        state: AttachedProtectionState,
        order: Option<OrderStatusReport>,
        error: Option<CommandError>,
    ) -> AttachedProtectionLeg {
        AttachedProtectionLeg {
            kind: self.kind,
            cloid: self.identity.cloid,
            state,
            trigger_price: Some(self.price),
            order,
            error,
        }
    }
}

pub(super) fn requested(command: &CompiledCommand) -> Option<Prices<'_>> {
    let (sl, tp) = match &command.action {
        Action::Market { sl, tp, .. } | Action::Limit { sl, tp, .. } => (sl.as_ref(), tp.as_ref()),
        _ => return None,
    };
    (sl.is_some() || tp.is_some()).then_some(Prices { sl, tp })
}

pub(super) async fn submit(
    live: &LiveExecution,
    expression: &str,
    command: &CompiledCommand,
    prices: Prices<'_>,
    quote: impl FnOnce() -> Option<QuoteTick>,
) -> Result<ExchangeResult, CommandError> {
    if command.reduce_only {
        return Err(unsupported(
            "Attached SL/TP is available for opening orders",
        ));
    }
    let execution = &live.execution;
    let side = match command.action {
        Action::Market {
            side,
            risk: false,
            stop: None,
            ..
        }
        | Action::Limit { side, .. } => side,
        _ => {
            return Err(unsupported(
                "Attached SL/TP requires plain market or limit sizing",
            ));
        }
    };
    let exit_side = match side {
        OrderSide::Buy => OrderSide::Sell,
        OrderSide::Sell => OrderSide::Buy,
    };
    let needs_leverage = [prices.sl, prices.tp]
        .into_iter()
        .flatten()
        .any(|price| price.unit == Unit::Percent);
    let ((), leverage) = tokio::try_join!(
        require_opening_side(execution, side),
        gain_loss::leverage_for(execution, needs_leverage),
    )?;
    let market_quote = if matches!(command.action, Action::Market { .. }) {
        Some(require_quote(quote())?)
    } else {
        None
    };
    let order = prepare_order(command, execution.instrument(), |side, slippage| {
        execution
            .market_price_with_slippage(&require_quote(market_quote)?, side, slippage)
            .map_err(invalid)
    })?;
    let reference = match (market_quote, side) {
        (Some(quote), OrderSide::Buy) => quote.ask_price,
        (Some(quote), OrderSide::Sell) => quote.bid_price,
        (None, _) => order
            .price
            .ok_or_else(|| invalid("Opening limit price is missing"))?,
    };
    let basis = leverage.map(|leverage| gain_loss::Basis {
        price: match market_quote {
            Some(quote) => {
                (quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::from(2)
            }
            None => reference.as_decimal(),
        },
        leverage,
    });
    let legs = [
        (ProtectionKind::StopLoss, prices.sl),
        (ProtectionKind::TakeProfit, prices.tp),
    ]
    .into_iter()
    .filter_map(|(kind, price)| price.map(|price| (kind, price)))
    .map(|(kind, price)| {
        Ok(Leg {
            kind,
            price: gain_loss::trigger_price(execution.instrument(), price, basis, side, kind)?,
            identity: execution.new_order_identity().map_err(command_error)?,
        })
    })
    .collect::<Result<Vec<_>, CommandError>>()?;
    let specs = legs.iter().map(Leg::spec).collect::<Vec<_>>();
    execution
        .validate_protection_legs(exit_side, &specs)
        .map_err(command_error)?;
    for leg in &legs {
        validate_trigger(side, leg.kind, leg.price, reference)?;
    }

    let parent = execution.new_order_identity().map_err(command_error)?;
    let identities = std::iter::once(&parent)
        .chain(legs.iter().map(|leg| &leg.identity))
        .map(|identity| (identity.cloid.as_str(), identity.client_order_id.as_str()))
        .collect::<Vec<_>>();
    if let Err(error) = live.journal.record_intents(&identities, expression).await {
        return Err(intent_error(live, error));
    }

    let (entry, outcomes) = if order.time_in_force == TimeInForce::Ioc {
        immediate_entry(live, order, parent, exit_side, &specs).await
    } else {
        limit_entry(live, order, parent, &specs).await
    };
    let mut reports = Vec::with_capacity(legs.len());
    for (leg, outcome) in legs.into_iter().zip(outcomes) {
        reports.push(record_leg(live, leg, outcome).await);
    }
    Ok(ExchangeResult::ProtectedEntry(ProtectedEntryResult {
        legs: reports,
        ..entry
    }))
}

async fn require_opening_side(
    execution: &TestnetExecution,
    side: OrderSide,
) -> Result<(), CommandError> {
    let opposite = match side {
        OrderSide::Buy => PositionSide::Short,
        OrderSide::Sell => PositionSide::Long,
    };
    let positions = timeout(CLOSE_POSITION_TIMEOUT, execution.positions())
        .await
        .map_err(|_| position_unavailable("the request timed out"))?
        .map_err(position_unavailable)?;
    if positions
        .iter()
        .any(|position| position.position_side == opposite && !position.quantity.is_zero())
    {
        return Err(CommandError::new(
            "opposite_position",
            "Attached SL/TP requires a flat position or an entry in the current position's direction",
        ));
    }
    Ok(())
}

fn validate_trigger(
    side: OrderSide,
    kind: ProtectionKind,
    trigger: Price,
    reference: Price,
) -> Result<(), CommandError> {
    let below = matches!(
        (side, kind),
        (OrderSide::Buy, ProtectionKind::StopLoss) | (OrderSide::Sell, ProtectionKind::TakeProfit)
    );
    if if below {
        trigger < reference
    } else {
        trigger > reference
    } {
        return Ok(());
    }
    let parameter = match kind {
        ProtectionKind::StopLoss => "sl",
        ProtectionKind::TakeProfit => "tp",
    };
    let direction = if below { "below" } else { "above" };
    Err(invalid(format!(
        "{parameter} must be strictly {direction} the entry reference price"
    )))
}

enum LegOutcome {
    Venue(ProtectionOutcome),
    NotPlaced,
}

type EntryOutcome = (ProtectedEntryResult, Vec<LegOutcome>);

async fn immediate_entry(
    live: &LiveExecution,
    order: TestnetOrder,
    parent: OrderIdentity,
    exit_side: OrderSide,
    specs: &[ProtectionSpec<'_>],
) -> EntryOutcome {
    let entry = live.execution.submit_with_identity(order, &parent).await;
    let result = record_entry(live, parent, entry).await;
    let outcomes = match confirmed_fill(result.entry.as_ref()) {
        Some(filled) => match live.execution.protect_legs(exit_side, filled, specs).await {
            Ok(outcomes) => venue_outcomes(outcomes, specs.len()),
            Err(error) => common_outcomes(&error, specs.len()),
        },
        _ => (0..specs.len()).map(|_| LegOutcome::NotPlaced).collect(),
    };
    (result, outcomes)
}

fn confirmed_fill(entry: Option<&OrderStatusReport>) -> Option<Quantity> {
    entry
        .map(|report| report.filled_qty)
        .filter(Quantity::is_positive)
}

async fn limit_entry(
    live: &LiveExecution,
    order: TestnetOrder,
    parent: OrderIdentity,
    specs: &[ProtectionSpec<'_>],
) -> EntryOutcome {
    match live.execution.submit_bracket(order, &parent, specs).await {
        Ok(report) => {
            let result = record_entry(live, parent, report.parent).await;
            (result, venue_outcomes(report.legs, specs.len()))
        }
        Err(error) => {
            let outcomes = common_outcomes(&error, specs.len());
            let result = record_entry(live, parent, Err(error)).await;
            (result, outcomes)
        }
    }
}

fn venue_outcomes(outcomes: Vec<ProtectionOutcome>, count: usize) -> Vec<LegOutcome> {
    if outcomes.len() == count {
        outcomes.into_iter().map(LegOutcome::Venue).collect()
    } else {
        (0..count)
            .map(|_| {
                LegOutcome::Venue(ProtectionOutcome::Unknown(SubmitError {
                    code: "order_outcome_unknown",
                    message: "Venue reply did not identify this protection leg".into(),
                }))
            })
            .collect()
    }
}

fn common_outcomes(error: &SubmitError, count: usize) -> Vec<LegOutcome> {
    (0..count)
        .map(|_| {
            let error = SubmitError {
                code: error.code,
                message: error.message.clone(),
            };
            let outcome = match error.code {
                "order_outcome_unknown" | "protection_outcome_unknown" => {
                    ProtectionOutcome::Unknown(error)
                }
                _ => ProtectionOutcome::Rejected(error),
            };
            LegOutcome::Venue(outcome)
        })
        .collect()
}

async fn record_entry(
    live: &LiveExecution,
    identity: OrderIdentity,
    outcome: Result<OrderStatusReport, SubmitError>,
) -> ProtectedEntryResult {
    let (entry, entry_error) = match outcome {
        Ok(report) => {
            record_ack(live, &report).await;
            (Some(report), None)
        }
        Err(error) => {
            record_failure(live, &identity, &error).await;
            (None, Some(command_error(error)))
        }
    };
    ProtectedEntryResult {
        entry_cloid: identity.cloid,
        entry,
        entry_error,
        legs: Vec::new(),
    }
}

async fn record_leg(live: &LiveExecution, leg: Leg, outcome: LegOutcome) -> AttachedProtectionLeg {
    use AttachedProtectionState as State;
    match outcome {
        LegOutcome::NotPlaced => {
            let reason = SubmitError {
                code: "entry_fill_unconfirmed",
                message: "No confirmed entry fill was available for this protection order".into(),
            };
            record_failure(live, &leg.identity, &reason).await;
            leg.result(State::NotPlaced, None, None)
        }
        LegOutcome::Venue(ProtectionOutcome::Confirmed(report)) => {
            record_ack(live, &report).await;
            let state = if report.order_status.is_closed() {
                State::Finished
            } else {
                State::Working
            };
            leg.result(state, Some(report), None)
        }
        LegOutcome::Venue(ProtectionOutcome::WaitingForFill) => {
            leg.result(State::WaitingForFill, None, None)
        }
        LegOutcome::Venue(ProtectionOutcome::WaitingForTrigger) => {
            live.request_recovery();
            leg.result(State::WaitingForTrigger, None, None)
        }
        LegOutcome::Venue(ProtectionOutcome::Rejected(error)) => {
            record_failure(live, &leg.identity, &error).await;
            leg.result(State::Rejected, None, Some(command_error(error)))
        }
        LegOutcome::Venue(ProtectionOutcome::Unknown(error)) => {
            live.request_recovery();
            leg.result(State::Unknown, None, Some(command_error(error)))
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::{OrderStatus, OrderType},
        identifiers::{AccountId, InstrumentId, VenueOrderId},
    };

    use super::*;

    #[test]
    fn ioc_protection_requires_a_confirmed_fill_and_uses_its_actual_size() {
        let requested = Quantity::from("0.006");
        let report = |status, filled_qty| {
            OrderStatusReport::new(
                AccountId::from("HYPERLIQUID-001"),
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                VenueOrderId::new("12345"),
                Some(OrderSide::Buy),
                OrderType::Market,
                TimeInForce::Ioc,
                status,
                requested,
                filled_qty,
                1.into(),
                2.into(),
                3.into(),
                None,
            )
        };
        let partial = Quantity::from("0.002");
        assert_eq!(confirmed_fill(None), None);
        assert_eq!(
            confirmed_fill(Some(&report(OrderStatus::Canceled, Quantity::zero(3)))),
            None
        );
        assert_eq!(
            confirmed_fill(Some(&report(OrderStatus::Filled, partial))),
            Some(partial)
        );
        assert_eq!(
            confirmed_fill(Some(&report(OrderStatus::Filled, requested))),
            Some(requested)
        );
    }

    #[test]
    fn triggers_must_be_on_the_expected_side_of_entry() {
        let reference = Price::from("50000");
        for (side, kind, valid, invalid) in [
            (OrderSide::Buy, ProtectionKind::StopLoss, "49000", "51000"),
            (OrderSide::Buy, ProtectionKind::TakeProfit, "51000", "49000"),
            (OrderSide::Sell, ProtectionKind::StopLoss, "51000", "49000"),
            (
                OrderSide::Sell,
                ProtectionKind::TakeProfit,
                "49000",
                "51000",
            ),
        ] {
            assert!(validate_trigger(side, kind, Price::from(valid), reference).is_ok());
            assert!(validate_trigger(side, kind, Price::from(invalid), reference).is_err());
            assert!(validate_trigger(side, kind, reference, reference).is_err());
        }
    }
}
