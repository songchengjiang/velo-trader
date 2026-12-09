use std::collections::HashSet;

use engine_dylib::hyperliquid::{
    PositionProtectionOrder, ProtectionKind, ProtectionOutcome, ProtectionSpec, SubmitError,
};
use nautilus_model::{
    enums::OrderSide,
    instruments::Instrument,
    reports::PositionStatusReport,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use velo_command::{
    dsl::{Expr, Unit},
    protocol::{CommandError, ExchangeResult, ProtectionKind as ResultKind, ProtectionLegResult},
};

use super::{
    LiveExecution, close_quantity, closing_quantity, command_error, gain_loss, invalid,
    position_reports, record_ack, record_failure,
};

pub(super) async fn update(
    live: &LiveExecution,
    expression: &str,
    amount: Option<&Expr>,
    stop: &Expr,
    take: &Expr,
) -> Result<ExchangeResult, CommandError> {
    let _full_position_guard = if amount.is_none() {
        Some(live.protection_update.try_lock().map_err(|_| {
            CommandError::new(
                "protection_update_busy",
                "A full-position protect command is already in progress",
            )
        })?)
    } else {
        None
    };
    let execution = &live.execution;
    let needs_leverage = [stop, take].iter().any(|price| price.unit == Unit::Percent);
    let (positions, leverage) = live
        .prepare_order(async {
            tokio::try_join!(
                position_reports(execution),
                gain_loss::leverage_for(execution, needs_leverage),
            )
        })
        .await?;
    let (side, position_size) = closing_quantity(&positions)?;
    let quantity = protection_quantity(execution.instrument(), amount, position_size)?;
    let basis = leverage
        .map(|leverage| -> Result<_, CommandError> {
            let price = entry_price(&positions)
                .ok_or_else(|| invalid("The current position did not provide an entry price"))?;
            Ok(gain_loss::Basis { price, leverage })
        })
        .transpose()?;

    let kinds = [ResultKind::StopLoss, ResultKind::TakeProfit];
    let triggers = [
        gain_loss::trigger_price(
            execution.instrument(),
            stop,
            basis,
            side.opposite(),
            kinds[0],
        )?,
        gain_loss::trigger_price(
            execution.instrument(),
            take,
            basis,
            side.opposite(),
            kinds[1],
        )?,
    ];
    let (kept, targets, full_position_cloids) = if quantity.is_none() {
        let cloids = live
            .journal
            .full_position_protection_cloids()
            .await
            .map_err(|error| {
                live.journal_error("position_protection_lookup", error);
                CommandError::new(
                    "order_journal_unavailable",
                    "Could not read previous full-position protect orders",
                )
            })?;
        let existing = live
            .prepare_order(async {
                execution
                    .full_position_protection(side, &cloids)
                    .await
                    .map_err(command_error)
            })
            .await?;
        let (kept, targets) = replacement_plan(existing, triggers, &cloids)?;
        (kept, targets, cloids)
    } else {
        ([None, None], Vec::new(), HashSet::new())
    };
    let mut receipts: [Option<ProtectionLegResult>; 2] = std::array::from_fn(|index| {
        kept[index].as_ref().map(|order| ProtectionLegResult {
            kind: kinds[index],
            cloid: order.cloid.clone().unwrap_or_else(|| "-".into()),
            trigger_price: Some(order.trigger),
            order: Some(order.report.clone()),
            error: None,
        })
    });
    if kept.iter().any(Option::is_none) {
        let identities = [
            execution.new_order_identity().map_err(command_error)?,
            execution.new_order_identity().map_err(command_error)?,
        ];
        let legs = [ProtectionKind::StopLoss, ProtectionKind::TakeProfit].map(|kind| {
            let index = leg_index(kind);
            ProtectionSpec {
                kind,
                trigger: triggers[index],
                identity: &identities[index],
            }
        });
        execution
            .validate_protection_legs(side, &legs)
            .map_err(command_error)?;
        let replacements: Vec<_> = legs
            .into_iter()
            .filter(|leg| kept[leg_index(leg.kind)].is_none())
            .collect();
        live.prepare_order(async {
            execution
                .validate_protection_against_mark(side, &replacements)
                .await
                .map_err(command_error)
        })
        .await?;
        let intents: Vec<_> = replacements
            .iter()
            .map(|leg| crate::risk::intent(expression, leg.identity, leg.order_type(), true, None))
            .collect();
        live.admit_orders(intents).await?;

        if !targets.is_empty()
            && let Err(error) = confirm_replacement(
                live,
                &targets,
                &kept,
                (side, position_size),
                basis,
                &full_position_cloids,
            )
            .await
        {
            for leg in &replacements {
                record_failure(live, leg.identity, &error).await;
            }
            live.request_recovery();
            return Err(command_error(error));
        }

        let submitted = match execution
            .protect_position_legs(side, quantity, &replacements)
            .await
        {
            Ok(outcomes) => outcomes,
            Err(error) => {
                for leg in &replacements {
                    record_failure(live, leg.identity, &error).await;
                }
                if !targets.is_empty() {
                    live.request_recovery();
                }
                return Err(command_error(error));
            }
        };
        for (leg, outcome) in replacements.into_iter().zip(submitted) {
            let index = leg_index(leg.kind);
            let (order, error) = match outcome {
                ProtectionOutcome::Confirmed(report) => {
                    record_ack(live, &report).await;
                    (Some(report), None)
                }
                ProtectionOutcome::Rejected(error) | ProtectionOutcome::Unknown(error) => {
                    record_failure(live, leg.identity, &error).await;
                    (None, Some(command_error(error)))
                }
                ProtectionOutcome::WaitingForFill | ProtectionOutcome::WaitingForTrigger => {
                    live.request_recovery();
                    let error = CommandError::new(
                        "protection_outcome_unknown",
                        "Check the protection order by CLOID with query order",
                    );
                    (None, Some(error))
                }
            };
            receipts[index] = Some(ProtectionLegResult {
                kind: kinds[index],
                cloid: leg.identity.cloid.clone(),
                trigger_price: Some(leg.trigger),
                order,
                error,
            });
        }
        if !targets.is_empty() {
            live.request_recovery();
        }
    }
    Ok(ExchangeResult::Protection(
        receipts.into_iter().flatten().collect(),
    ))
}

fn protection_quantity(
    instrument: &dyn Instrument,
    amount: Option<&Expr>,
    position: Quantity,
) -> Result<Option<Quantity>, CommandError> {
    amount
        .map(|amount| close_quantity(instrument, Some(amount), position))
        .transpose()
}

fn entry_price(positions: &[PositionStatusReport]) -> Option<Decimal> {
    positions
        .iter()
        .find(|position| !position.quantity.is_zero())
        .and_then(|position| position.avg_px_open)
}

fn leg_index(kind: ProtectionKind) -> usize {
    match kind {
        ProtectionKind::StopLoss => 0,
        ProtectionKind::TakeProfit => 1,
    }
}

fn replacement_plan(
    orders: Vec<PositionProtectionOrder>,
    triggers: [Price; 2],
    full_position_cloids: &HashSet<String>,
) -> Result<([Option<PositionProtectionOrder>; 2], Vec<u64>), CommandError> {
    let mut by_leg = [Vec::new(), Vec::new()];
    for order in orders {
        by_leg[leg_index(order.kind)].push(order);
    }
    let mut kept = [None, None];
    let mut targets = Vec::new();
    for (index, mut orders) in by_leg.into_iter().enumerate() {
        if let [order] = orders.as_slice()
            && order.is_market
            && order.trigger == triggers[index]
            && order.quantity.is_zero()
        {
            kept[index] = orders.pop();
            continue;
        }
        if orders.len() > 1
            && orders.iter().any(|order| {
                !order
                    .cloid
                    .as_ref()
                    .is_some_and(|cloid| full_position_cloids.contains(cloid))
            })
        {
            let ids = orders
                .iter()
                .take(4)
                .map(|order| order.oid.to_string())
                .collect::<Vec<_>>();
            return Err(CommandError::new(
                "ambiguous_position_protection",
                format!(
                    "Multiple {:?} orders for the selected position ({}). Review them with query orders before using protect.",
                    orders[0].kind,
                    ids.join(", ")
                ),
            ));
        }
        targets.extend(orders.into_iter().map(|order| order.oid));
    }
    Ok((kept, targets))
}

async fn confirm_replacement(
    live: &LiveExecution,
    targets: &[u64],
    kept: &[Option<PositionProtectionOrder>; 2],
    position: (OrderSide, Quantity),
    basis: Option<gain_loss::Basis>,
    full_position_cloids: &HashSet<String>,
) -> Result<(), SubmitError> {
    let execution = &live.execution;
    let cancellation = execution.cancel_position_protection(targets).await;
    cancellation?;

    let incomplete = |detail: String| {
        SubmitError::new(
            "protection_update_incomplete",
            format!(
                "Old protection canceled, replacement not sent. {detail} Check query orders and query positions."
            ),
        )
    };
    let (positions, active) = tokio::try_join!(position_reports(execution), async {
        execution
            .full_position_protection(position.0, full_position_cloids)
            .await
            .map_err(command_error)
    })
    .map_err(|error| incomplete(error.message))?;
    if closing_quantity(&positions).ok() != Some(position)
        || basis.is_some_and(|basis| entry_price(&positions) != Some(basis.price))
    {
        return Err(incomplete(
            "The selected position changed during the update.".into(),
        ));
    }
    if active.len() != kept.iter().flatten().count()
        || active.iter().any(|order| {
            kept[leg_index(order.kind)].as_ref().map(|keep| keep.oid) != Some(order.oid)
        })
    {
        return Err(incomplete(
            "Active protection changed during the update.".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::{OrderStatus, OrderType, TimeInForce},
        identifiers::{AccountId, InstrumentId, VenueOrderId},
        reports::OrderStatusReport,
    };
    use velo_command::dsl::{Action, compile};

    use super::*;

    #[test]
    fn position_percentage_floors_to_the_lot_size_and_stays_fixed_at_one_hundred() {
        let instrument = crate::command::instrument().unwrap();
        let position = Quantity::from("0.021");
        let size_for = |expression| {
            let Action::Protect { amount, .. } = compile(expression).unwrap().action else {
                unreachable!();
            };
            protection_quantity(&instrument, amount.as_ref(), position)
        };
        assert_eq!(
            size_for("protect 33.3% sl 5% tp 10%").unwrap(),
            Some(Quantity::from("0.006"))
        );
        assert_eq!(
            size_for("protect 100% sl 5% tp 10%").unwrap(),
            Some(position)
        );
        assert_eq!(size_for("protect sl 5% tp 10%").unwrap(), None);
        assert!(size_for("protect 1% sl 5% tp 10%").is_err());
    }

    #[test]
    fn position_percentage_just_below_one_lot_does_not_round_up() {
        let instrument = crate::command::instrument().unwrap();
        let Action::Protect { amount, .. } =
            compile("protect 9.999999999999999999999999999% sl 5% tp 10%")
                .unwrap()
                .action
        else {
            unreachable!();
        };
        let error =
            protection_quantity(&instrument, amount.as_ref(), Quantity::from("0.010")).unwrap_err();
        assert_eq!(
            error.message,
            "The position percentage is too small for one instrument size increment"
        );
    }

    #[test]
    fn full_position_update_replaces_only_changed_or_legacy_fixed_legs() {
        let triggers = [Price::from("49000"), Price::from("51000")];
        let dynamic = Quantity::zero(5);
        let orders = || {
            vec![
                order(1, ProtectionKind::StopLoss, Price::from("48000"), dynamic),
                order(2, ProtectionKind::TakeProfit, triggers[1], dynamic),
            ]
        };
        let (kept, targets) = replacement_plan(orders(), triggers, &HashSet::new()).unwrap();
        assert_eq!(targets, [1]);
        assert_eq!(kept[1].as_ref().unwrap().oid, 2);

        let legacy = vec![
            order(
                1,
                ProtectionKind::StopLoss,
                triggers[0],
                Quantity::from("0.00021"),
            ),
            order(
                2,
                ProtectionKind::TakeProfit,
                triggers[1],
                Quantity::from("0.00021"),
            ),
        ];
        let (kept, targets) =
            replacement_plan(legacy, triggers, &HashSet::from(["1".into(), "2".into()])).unwrap();
        assert_eq!(targets, [1, 2]);
        assert!(kept.iter().all(Option::is_none));
    }

    #[test]
    fn known_legacy_duplicates_are_replaced_and_other_conflicts_are_reported() {
        let triggers = [Price::from("49000"), Price::from("51000")];
        let quantity = Quantity::from("0.00021");
        let orders = || {
            vec![
                order(1, ProtectionKind::StopLoss, triggers[0], quantity),
                order(2, ProtectionKind::StopLoss, triggers[0], quantity),
                order(3, ProtectionKind::TakeProfit, triggers[1], quantity),
                order(4, ProtectionKind::TakeProfit, triggers[1], quantity),
            ]
        };
        let managed = (1..=4).map(|oid| oid.to_string()).collect();
        let (kept, targets) = replacement_plan(orders(), triggers, &managed).unwrap();
        assert_eq!(targets, [1, 2, 3, 4]);
        assert!(kept.iter().all(Option::is_none));

        let error = replacement_plan(orders(), triggers, &HashSet::new()).unwrap_err();
        assert_eq!(error.code, "ambiguous_position_protection");
    }

    fn order(
        oid: u64,
        kind: ProtectionKind,
        trigger: Price,
        quantity: Quantity,
    ) -> PositionProtectionOrder {
        PositionProtectionOrder {
            oid,
            kind,
            trigger,
            quantity,
            cloid: Some(oid.to_string()),
            is_market: true,
            report: OrderStatusReport::new(
                AccountId::from("HYPERLIQUID-001"),
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                VenueOrderId::new(oid.to_string()),
                Some(OrderSide::Sell),
                match kind {
                    ProtectionKind::StopLoss => OrderType::StopMarket,
                    ProtectionKind::TakeProfit => OrderType::MarketIfTouched,
                },
                TimeInForce::Gtc,
                OrderStatus::Accepted,
                quantity,
                Quantity::zero(5),
                1.into(),
                2.into(),
                3.into(),
                None,
            ),
        }
    }
}
