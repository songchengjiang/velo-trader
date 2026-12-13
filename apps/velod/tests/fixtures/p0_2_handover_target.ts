import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "target_probe",
  description: "Submit an explicit order after handover",
  execute(ctx) {
    void ctx.trade.limit({ side: "BUY", amount: "0.007", price: "49000" });
    return { requested: true };
  },
});

export default VeloStrategy({
  on_start(ctx) {
    ctx.log("target-started");
  },
  on_quote(ctx, quote) {
    if (Number(quote.bid_price) === 49990) ctx.log("target-quote-barrier");
  },
  on_order_event(ctx, event) {
    if (event.type === "OrderFilled") ctx.log(`target-fill:${event.venue_order_id}:${event.strategy_id}`);
  },
  on_position_event(ctx, event) {
    ctx.log(`target-position:${event.position_id}:${event.signed_qty}:${event.strategy_id}`);
  },
  on_smart_order_event(ctx, event) {
    ctx.log(`target-smart-order:${event.parent.parent_id}:${event.strategy_id}`);
  },
});
