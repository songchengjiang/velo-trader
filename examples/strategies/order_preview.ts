import { defineStrategy, type StrategyTradeError } from "@velo/strategy-sdk";

const amount = "0.001";
const trigger = "51000";
const limitPrice = "51100";

export default defineStrategy({
  on_start(ctx) {
    const instrument = ctx.query.instrument().instrument;

    void ctx.trade.stop({
      side: "BUY",
      amount,
      trigger,
      limit_price: limitPrice,
    }).then(({ simulated, exchange }) => {
      if (simulated) {
        ctx.log(
          `Paper stop-limit request: BUY ${amount} ${instrument} trigger=${trigger} limit=${limitPrice}`,
        );
        return;
      }
      if (exchange?.kind !== "order") {
        throw new Error("Expected an exchange order receipt");
      }

      const order = exchange.data;
      const orderTrigger = order.trigger_price ?? trigger;
      const orderLimit = order.price ?? limitPrice;
      ctx.log(
        `Exchange stop-limit order: ${order.order_side} ${order.quantity} ${order.instrument_id} trigger=${orderTrigger} limit=${orderLimit} status=${order.order_status} order_id=${order.venue_order_id}`,
      );
    }).catch((error: StrategyTradeError) => {
      ctx.log(
        `Stop-limit order failed (${error.code ?? "error"}): ${error.message}`,
      );
    });
  },
});
