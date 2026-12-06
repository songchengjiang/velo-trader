import { defineStrategy, type StrategyTradeError } from "@velo/strategy-sdk";

const amount = "0.001";
const trigger = "51000";
const limitPrice = "51100";

let placement: "pending" | "unknown" | { orderId: string; instrument: string } | undefined;

export default defineStrategy({
  on_start(ctx) {
    const instrument = ctx.query.instrument().instrument;

    placement = "pending";
    void ctx.trade.stop({
      side: "BUY",
      amount,
      trigger,
      limit_price: limitPrice,
    }).then(({ simulated, exchange }) => {
      if (simulated) {
        placement = undefined;
        ctx.log(
          `Paper stop-limit request: BUY ${amount} ${instrument} trigger=${trigger} limit=${limitPrice}`,
        );
        return;
      }
      if (exchange?.kind !== "order") {
        placement = "unknown";
        ctx.log("Stop-limit submission returned no exchange order receipt.");
        return;
      }

      const order = exchange.data;
      if (order.instrument_id !== instrument || order.order_type !== "STOP_LIMIT") {
        placement = "unknown";
        ctx.log("Stop-limit submission returned an unexpected instrument or order type.");
        return;
      }
      placement = undefined;
      if (
        order.order_status === "ACCEPTED" || order.order_status === "TRIGGERED" ||
        order.order_status === "PARTIALLY_FILLED"
      ) {
        placement = /^[1-9]\d*$/.test(order.venue_order_id)
          ? { orderId: order.venue_order_id, instrument }
          : "unknown";
      }
      const orderTrigger = order.trigger_price ?? trigger;
      const orderLimit = order.price ?? limitPrice;
      ctx.log(
        `Exchange stop-limit order: ${order.order_side} ${order.quantity} ${order.instrument_id} trigger=${orderTrigger} limit=${orderLimit} status=${order.order_status} order_id=${order.venue_order_id}`,
      );
    }).catch((error: StrategyTradeError) => {
      placement = error.code === "order_outcome_unknown" ? "unknown" : undefined;
      ctx.log(
        `Stop-limit order failed (${error.code ?? "error"}): ${error.message}`,
      );
    });
  },

  on_stop(ctx) {
    if (placement === undefined) return;
    if (typeof placement === "string") {
      throw new Error("Stop-limit order has no confirmed venue ID. Verify the placement result before retrying.");
    }

    const { orderId, instrument } = placement;
    try {
      const current = ctx.query.order(orderId, instrument);
      if (current?.order.oid === orderId) {
        const status = current.status.toLowerCase();
        if (
          status === "filled" || status === "scheduledcancel" ||
          status.endsWith("canceled") || status.endsWith("rejected")
        ) {
          placement = undefined;
          ctx.log(`Stop-limit order is already ${current.status}: order_id=${orderId}`);
          return;
        }
      }
    } catch {
      // An unsuccessful status lookup still leaves the confirmed venue ID available.
    }

    void ctx.trade.cancel({ order_id: orderId }).then(({ simulated, exchange }) => {
      if (simulated || exchange?.kind !== "cancel" || exchange.data.order_id !== orderId) {
        throw new Error("Expected a cancellation receipt for the stop-limit order");
      }
      placement = undefined;
      ctx.log(`Exchange canceled stop-limit order: order_id=${orderId}`);
    }).catch((error: StrategyTradeError) => {
      ctx.log(
        `Stop-limit cancellation failed for order_id=${orderId} (${error.code ?? "error"}): ${error.message}`,
      );
    });
  },
});
