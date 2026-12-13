import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    void ctx.trade.chase({ side: "BUY", amount: "0.02000", target: "49000", duration_ms: 60000 });
  },
  on_order_event(ctx, event) {
    if (event.type === "OrderFilled") ctx.log("late-execution");
  },
  on_position_event(ctx) {
    ctx.log("late-execution");
  },
  on_smart_order_event(ctx, event) {
    if (Number(event.parent.filled_qty) > 0) ctx.log("late-execution");
  },
});
