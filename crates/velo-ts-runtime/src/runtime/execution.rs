// SPDX-License-Identifier: LGPL-3.0-or-later
use nautilus_model::enums::LiquiditySide;
use serde::{Serialize, Serializer, ser::SerializeMap};
use velo_strategy_step::StrategyExecutionEvent;

/// Explicit SDK allowlist. Serialize directly into V8 without an intermediate
/// JSON tree or exposing fields added to the engine's event structs.
pub(super) struct ExecutionPayload<'a>(pub &'a StrategyExecutionEvent);

impl Serialize for ExecutionPayload<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use StrategyExecutionEvent::*;
        let mut out = serializer.serialize_map(None)?;
        macro_rules! fields {
            ($event:ident, $($field:ident),+ $(,)?) => {
                $(out.serialize_entry(stringify!($field), &$event.$field)?;)+
            };
        }
        macro_rules! common {
            ($event:ident, $kind:literal) => {
                out.serialize_entry("type", $kind)?;
                fields!($event, strategy_id, instrument_id, event_id);
                out.serialize_entry("ts_event", &$event.ts_event.as_millis())?;
            };
        }
        macro_rules! order {
            ($event:ident, $kind:literal, $($field:ident),+) => {{
                common!($event, $kind);
                fields!($event, client_order_id, $($field),+);
                if let Some(id) = $event.causation_id {
                    out.serialize_entry("causation_id", &id)?;
                }
            }};
        }
        macro_rules! position {
            ($event:ident, $kind:literal) => {{
                common!($event, $kind);
                fields!(
                    $event,
                    position_id,
                    account_id,
                    opening_order_id,
                    entry,
                    side,
                    signed_qty,
                    quantity,
                    last_qty,
                    last_px,
                    currency,
                    avg_px_open
                );
                out.serialize_entry(
                    "realized_pnl",
                    &$event.realized_pnl.map(|m| m.as_decimal().to_string()),
                )?;
            }};
        }
        macro_rules! after_open {
            ($event:ident, $kind:literal) => {{
                position!($event, $kind);
                fields!($event, peak_quantity, avg_px_close, realized_return);
                out.serialize_entry("ts_opened", &$event.ts_opened.as_millis())?;
                out.serialize_entry(
                    "unrealized_pnl",
                    &$event.unrealized_pnl.as_decimal().to_string(),
                )?;
            }};
        }
        match self.0 {
            OrderAccepted(e) => order!(
                e,
                "OrderAccepted",
                reconciliation,
                venue_order_id,
                account_id
            ),
            OrderCanceled(e) => {
                order!(
                    e,
                    "OrderCanceled",
                    reconciliation,
                    venue_order_id,
                    account_id
                );
                if let Some(reason) = e.reason {
                    out.serialize_entry("reason", &reason)?;
                }
            }
            OrderCancelDenied(e) => order!(e, "OrderCancelDenied", reason),
            OrderCancelRejected(e) => order!(
                e,
                "OrderCancelRejected",
                reconciliation,
                venue_order_id,
                account_id,
                reason
            ),
            OrderDenied(e) => order!(e, "OrderDenied", reason),
            OrderExpired(e) => order!(
                e,
                "OrderExpired",
                reconciliation,
                venue_order_id,
                account_id
            ),
            OrderFilled(e) => {
                order!(
                    e,
                    "OrderFilled",
                    reconciliation,
                    venue_order_id,
                    account_id,
                    trade_id,
                    order_side,
                    order_type,
                    last_qty,
                    last_px,
                    currency,
                    position_id,
                    info
                );
                let liquidity = match e.liquidity_side {
                    LiquiditySide::Maker => "MAKER",
                    LiquiditySide::Taker => "TAKER",
                    LiquiditySide::NoLiquiditySide => "UNKNOWN",
                };
                out.serialize_entry("liquidity_side", liquidity)?;
                out.serialize_entry(
                    "commission",
                    &e.commission.map(|m| m.as_decimal().to_string()),
                )?;
            }
            OrderModifyDenied(e) => order!(e, "OrderModifyDenied", reason),
            OrderModifyRejected(e) => order!(
                e,
                "OrderModifyRejected",
                reconciliation,
                venue_order_id,
                account_id,
                reason
            ),
            OrderRejected(e) => order!(
                e,
                "OrderRejected",
                reconciliation,
                account_id,
                reason,
                due_post_only
            ),
            OrderTriggered(e) => order!(
                e,
                "OrderTriggered",
                reconciliation,
                venue_order_id,
                account_id
            ),
            OrderUpdated(e) => order!(
                e,
                "OrderUpdated",
                reconciliation,
                venue_order_id,
                account_id,
                quantity,
                price,
                trigger_price
            ),
            PositionOpened(e) => position!(e, "PositionOpened"),
            PositionChanged(e) => after_open!(e, "PositionChanged"),
            PositionClosed(e) => {
                after_open!(e, "PositionClosed");
                fields!(e, closing_order_id);
                out.serialize_entry("ts_closed", &e.ts_closed.map(|t| t.as_millis()))?;
                out.serialize_entry("duration_ms", &e.duration.as_millis())?;
            }
        }
        out.end()
    }
}
