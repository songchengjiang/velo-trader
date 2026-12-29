import { VeloStrategy } from "@velo/strategy-sdk";

let sent = false;

export default VeloStrategy({
  on_quote(ctx, quote) {
    if (!sent && quote.ts_event === 1704083259443) {
      sent = true;
      ctx.log(`Replay entry intent ${quote.ts_event}`);
      void ctx.trade.market({ side: "BUY", amount: "0.00100" });
    }
  },
  on_order_event(ctx, event) {
    if (event.type === "OrderFilled") {
      const order = ctx.query.order(event.venue_order_id) as {
        order_status: string;
        venue_order_id: string;
      } | null;
      if (order?.order_status !== "FILLED" || order.venue_order_id !== event.venue_order_id) {
        throw new Error("Replay order lookup did not return a standard filled order report");
      }
      ctx.log(`Replay OrderFilled ${event.order_side} ${event.last_qty} ${event.last_px}`);
    } else {
      ctx.log(`Replay ${event.type}`);
    }
  },
  on_position_event(ctx, event) {
    ctx.log(`Replay ${event.type}`);
    if (event.type === "PositionOpened") {
      const account = ctx.query.balance() as {
        base_currency: string;
        balances: readonly unknown[];
      };
      if (account.base_currency !== "USDC" || !account.balances.length) {
        throw new Error("Replay account projection is unavailable");
      }
      void ctx.trade.market({ side: "SELL", amount: "0.00100", reduce_only: true });
    }
  },
});
