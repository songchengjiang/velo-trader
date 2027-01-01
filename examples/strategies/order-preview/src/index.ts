// SPDX-License-Identifier: MIT OR Apache-2.0
import { defineStrategy, type OrderEvent } from "@velo/strategy-sdk";

const AMOUNT = "0.001";
const TRIGGER = "51000";
const LIMIT_PRICE = "51100";

let activeOrderId: string | undefined;

export default defineStrategy({
  on_start(ctx) {
    const cloid = ctx.trade.stop({
      side: "BUY",
      amount: AMOUNT,
      trigger: TRIGGER,
      limit_price: LIMIT_PRICE,
    });
    activeOrderId = cloid;
    ctx.log(`Submitted stop-limit order: cloid=${cloid} trigger=${TRIGGER} limit=${LIMIT_PRICE}`);
  },

  on_order_event(ctx, event: OrderEvent) {
    if (event.client_order_id !== activeOrderId) return;
    switch (event.type) {
      case "OrderAccepted":
        ctx.log(`Order accepted: cloid=${event.client_order_id} venue_order_id=${event.venue_order_id}`);
        break;
      case "OrderTriggered":
        ctx.log(`Order triggered: cloid=${event.client_order_id}`);
        break;
      case "OrderFilled":
        ctx.log(`Order filled: cloid=${event.client_order_id} qty=${event.last_qty} px=${event.last_px}`);
        activeOrderId = undefined;
        break;
      case "OrderCanceled":
      case "OrderExpired":
        ctx.log(`Order closed (${event.type}): cloid=${event.client_order_id}`);
        activeOrderId = undefined;
        break;
      case "OrderRejected":
      case "OrderDenied":
        ctx.log(`Order rejected (${event.type}): ${event.reason}`);
        activeOrderId = undefined;
        break;
      case "OrderCancelRejected":
      case "OrderCancelDenied":
        ctx.log(`Cancel failed (${event.type}): ${event.reason}`);
        break;
      default:
        break;
    }
  },

  on_stop(ctx) {
    if (activeOrderId === undefined) return;
    ctx.trade.cancel({ order_id: activeOrderId });
    ctx.log(`Requested cancel on stop: cloid=${activeOrderId}`);
    activeOrderId = undefined;
  },
});
