// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared cache reads at strategy decision time. Dispatch and risk admission
//! recheck their own invariants when the command actually becomes eligible.
use nautilus_common::cache::{Cache, OrderRef};
use nautilus_model::{
    accounts::Account,
    enums::{OrderSide, PositionSide},
    identifiers::{AccountId, ClientOrderId, InstrumentId, PositionId, StrategyId, Venue},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
};
use rust_decimal::Decimal;
use velo_command::protocol::CommandError;
use velo_strategy_step::StrategyTrade;

use super::OrderPlanner;

#[derive(Default)]
pub struct StrategySizing {
    pub available_quote_balance: Option<Decimal>,
    pub open_position_qty: Option<(OrderSide, Decimal)>,
    pub position_id: Option<PositionId>,
}

impl StrategySizing {
    /// Live and Paper are pinned to one account. A historical run can size
    /// against a venue's simulated account before the position has an account binding.
    #[must_use]
    pub fn from_cache(
        cache: &Cache,
        strategy_id: StrategyId,
        instrument: &InstrumentAny,
        scope: Option<(Venue, AccountId)>,
    ) -> Self {
        let id = instrument.id();
        let available_quote_balance = match scope {
            Some((_, account)) => cache.account_ref(&account),
            None => cache.account_for_venue(&id.venue),
        }
        .and_then(|a| a.balance_free(Some(instrument.quote_currency())))
        .map(|m| m.as_decimal());
        let (venue, account) = scope.unzip();
        let position = cache
            .positions_open_refs(
                venue.as_ref(),
                Some(&id),
                Some(&strategy_id),
                account.as_ref(),
                None,
            )
            .into_iter()
            .find(|p| !p.quantity.is_zero());
        let open_position_qty = position.as_ref().map(|p| {
            let side = if p.side == PositionSide::Short {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            (side, p.quantity.as_decimal().abs())
        });
        Self {
            available_quote_balance,
            open_position_qty,
            position_id: position.map(|p| p.id),
        }
    }
}

impl OrderPlanner {
    /// Cancels and modifications use the referenced order, never a new order size.
    pub fn is_strategy_submission(trade: &StrategyTrade) -> bool {
        trade.creates_order()
            && !matches!(
                trade,
                StrategyTrade::Amend { .. } | StrategyTrade::BatchModify { .. }
            )
    }

    /// Resolve and validate the same borrowed order used to compute the new total.
    pub fn strategy_order(
        cache: &Cache,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        cid: ClientOrderId,
    ) -> Result<OrderRef<'_>, CommandError> {
        let order = cache.order_ref(&cid).ok_or_else(|| {
            CommandError::new("order_not_found", format!("Order {cid} not found"))
        })?;
        if order.strategy_id() != strategy_id {
            return Err(CommandError::new(
                "unauthorized_order",
                format!("Order {cid} is not owned by strategy {strategy_id}"),
            ));
        }
        if order.instrument_id() != instrument_id {
            return Err(CommandError::new(
                "instrument_mismatch",
                format!(
                    "Order {cid} belongs to {}, not {instrument_id}",
                    order.instrument_id()
                ),
            ));
        }
        Ok(order)
    }
}
